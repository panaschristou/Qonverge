"""Synthetic QEC workloads and cross-checks for the native scheduler."""

from __future__ import annotations

import copy
import math
import random
from collections.abc import Mapping

from hybridqc.hcu.runtime_profiles import ControlRuntimeModel, DWaveQAModel, IBMDQCModel
from hybridqc.hcu.topology import HCUCompleteGraph, make_default_hcu_graph
from hybridqc.modeling.simulation import SimulationConfig
from hybridqc.native import (
    NativeConfig,
    NativeJobSpec,
    NativePolicyConfig,
    NativeSchedulerConfig,
    NativeSummary,
    build_native_config,
    normalize_jobs,
    prepare_inputs,
    simulate_once,
)
from hybridqc.subroutines.circuit_cutting import CircuitCuttingConfig
from hybridqc.subroutines.compilation import CompilationConfig
from hybridqc.subroutines.qec import QECConfig
from hybridqc.subroutines.qem import QEMConfig
from hybridqc.workloads import (
    WORKLOAD_PROFILES,
    DQCPubSpec,
    JobSpec,
    make_mixed_workload_jobs,
    make_workload_jobs,
)
from hybridqc.workloads.profiles import PES_VQE_CYCLE

QEC_LADDER_DQC_CIRCUIT_MIN = 5
QEC_LADDER_DQC_CIRCUIT_MAX = 10
QEC_LADDER_DQC_REP_DELAY_S = 250.0e-6
SUMMARY_TIME_ABS_TOL = 5.0e-12


def qec_workload_ladder_jobs(
    workload_name: str,
    n_jobs: int,
    *,
    workload_scale: float = 0.001,
) -> list[JobSpec]:
    """Build deterministic, bounded PUB inputs for QEC validation sweeps."""
    if workload_name == "pes_vqe_cycle":
        return _cap_dqc_pubs(_pes_vqe_cycle_jobs(n_jobs), seed=23)
    if workload_name == "mixed":
        workload_names = ("pipeline", "job_shop", "unit_commitment", "vqe")
        jobs = make_mixed_workload_jobs(
            workload_names,
            jobs_per_workload=n_jobs,
            seed=17,
            arrivals=[0.0] * (len(workload_names) * n_jobs),
            workload_scale=workload_scale,
        )
        return _cap_dqc_pubs(jobs, seed=17)
    jobs = make_workload_jobs(
        workload_name,
        n_jobs,
        seed=11,
        arrivals=[0.0] * n_jobs,
        workload_scale=workload_scale,
    )
    return _cap_dqc_pubs(jobs, seed=11)


def qec_workload_ladder_config(execution: str) -> QECConfig:
    """Build the common bounded-buffer QEC process for one scheduler mode."""
    scheduler_execution(execution)
    return QECConfig(
        enabled=True,
        model="full_stage",
        mode="pipelined",
        decoder="mwpm",
        decode_device="GPU",
        code_family="surface_rotated",
        code_distance=3,
        rounds=0,
        cycle_s=1.1e-6,
        interval_scope="stage",
        ctrl_readout_s=0.15e-6,
        decode_s=0.25e-6,
        ctrl_apply_s=0.10e-6,
        syndrome_bytes=1024,
        feedback_bytes=256,
        backlog_limit=1,
    )


def qec_workload_ladder_graph(
    workload_name: str,
    n_jobs: int,
) -> HCUCompleteGraph | None:
    """Provide extra DQC capacity for intentionally large burst rows."""
    if n_jobs >= 32 and workload_name in {"mixed", "pes_vqe_cycle"}:
        return make_default_hcu_graph(
            cpu_num_devices=2,
            gpu_num_devices=1,
            dqc_qubits=512,
        )
    return None


def prepare_qec_case(
    jobs: list[JobSpec],
    qec: QECConfig,
    *,
    execution: str = "microstep",
    graph: HCUCompleteGraph | None = None,
    sim_cfg: SimulationConfig | None = None,
) -> tuple[NativeConfig, list[NativeJobSpec]]:
    """Build a matched workload/configuration pair without executing it."""
    mode = scheduler_execution(execution)
    graph = graph or make_default_hcu_graph(cpu_num_devices=2, gpu_num_devices=1)
    sim_cfg = sim_cfg or SimulationConfig(seed=3)
    qa_model = DWaveQAModel()
    dqc_model = IBMDQCModel(subjob_overhead_s=0.05)
    control_runtime = ControlRuntimeModel()
    policy = NativePolicyConfig(name="operation_fifo_v1", params={})
    compilation = CompilationConfig(enabled=False)
    cutting = CircuitCuttingConfig(enabled=False)
    qem = QEMConfig(enabled=False)
    config = build_native_config(
        graph=graph,
        sim_cfg=sim_cfg,
        policy=policy,
        qa_model=qa_model,
        dqc_model=dqc_model,
        control_runtime=control_runtime,
        compilation_cfg=compilation,
        cutting_cfg=cutting,
        qem_cfg=qem,
        qec_cfg=copy.deepcopy(qec),
        scheduler_cfg=NativeSchedulerConfig(
            execution=mode,
        ),
    )
    native_jobs = normalize_jobs(
        copy.deepcopy(jobs),
        graph=graph,
        qa_model=qa_model,
        dqc_model=dqc_model,
        control_runtime=control_runtime,
        compilation_cfg=compilation,
        cutting_cfg=cutting,
        qem_cfg=qem,
        qec_cfg=qec,
        policy=policy,
        sim_seed=sim_cfg.seed,
    )
    return config, native_jobs


def run_qec_case(
    jobs: list[JobSpec],
    qec: QECConfig,
    *,
    execution: str = "microstep",
    graph: HCUCompleteGraph | None = None,
    sim_cfg: SimulationConfig | None = None,
) -> NativeSummary:
    """Execute one synthetic case on the native scheduler."""
    config, native_jobs = prepare_qec_case(
        jobs, qec, execution=execution, graph=graph, sim_cfg=sim_cfg,
    )
    return simulate_once(
        config,
        native_jobs,
        prepared_inputs=prepare_inputs(config, native_jobs),
    )


def scheduler_execution(value: str) -> str:
    """Validate the explicit execution setting."""
    normalized = str(value).strip().lower()
    if normalized in {"explicit", "microstep", "auto"}:
        return "microstep"
    raise ValueError(f"unsupported QEC validation execution {value!r}")


def assert_qec_runtime_summary_matches(
    observed: NativeSummary,
    expected: NativeSummary,
    *,
    jobs_completed: int,
) -> None:
    """Check completion, service, waits and work counts across equivalent requests."""
    assert observed.jobs_completed == expected.jobs_completed == jobs_completed
    assert math.isclose(
        observed.total_time_s,
        expected.total_time_s,
        rel_tol=0.0,
        abs_tol=SUMMARY_TIME_ABS_TOL,
    )
    for field in (
        "job_end_s",
        "qec_start_s",
        "qec_final_apply_s",
        "stage_service_time_s",
        "stage_wait_time_s",
        "device_busy_s",
    ):
        _assert_float_map_close(
            getattr(observed, field),
            getattr(expected, field),
        )
    assert observed.stage_count == expected.stage_count


def _assert_float_map_close(
    left: Mapping[object, float],
    right: Mapping[object, float],
) -> None:
    assert left.keys() == right.keys()
    for key in left:
        assert math.isclose(
            float(left[key]),
            float(right[key]),
            rel_tol=0.0,
            abs_tol=SUMMARY_TIME_ABS_TOL,
        ), (key, left[key], right[key])


def _pes_vqe_cycle_jobs(n_jobs: int) -> list[JobSpec]:
    return [
        JobSpec(
            job_id=index + 1,
            pipeline=PES_VQE_CYCLE,
            dqc_num_circuits=1,
            dqc_shots=1,
            dqc_circuit_len_us=5.0,
            dqc_logical_qubits=4,
            arrive_time_s=0.0,
            t_mid_gpu_s=0.25e-6,
            classical_devices={"MID": "GPU"},
            dqc_in_bytes=128,
            dqc_out_bytes=128,
        )
        for index in range(n_jobs)
    ]


def _has_dqc_execution(job: JobSpec) -> bool:
    return "DQC" in (job.pipeline or ()) and job.effective_dqc_pub_count() > 0


def _materialize_dqc_pubs(
    job: JobSpec,
    pub_count: int,
    *,
    seed: int,
    ordinal: int,
) -> tuple[DQCPubSpec, ...]:
    rng = random.Random(seed * 2_000_003 + int(job.job_id) * 37 + ordinal * 101)
    scale = float(job.meta.get("workload_scale", 1.0))
    profile = WORKLOAD_PROFILES.get(str(job.workload))
    pubs: list[DQCPubSpec] = []
    for pub_index in range(pub_count):
        if profile is None:
            shots = max(1, int(job.dqc_shots))
            protected_lifetime_us = max(0.0, float(job.dqc_circuit_len_us))
        else:
            shots = _scaled_int_sample(rng, profile.dqc_shots, scale)
            protected_lifetime_us = _scaled_float_sample(
                rng,
                profile.dqc_circuit_len_us,
                scale,
            )
        pubs.append(
            DQCPubSpec(
                pub_id=f"{job.workload}-{job.job_id}-pub-{pub_index}",
                protected_lifetime_us=protected_lifetime_us,
                shots=shots,
                readout_reset_s=QEC_LADDER_DQC_REP_DELAY_S,
                parameter_bindings=max(1, int(job.dqc_parameter_bindings_per_pub)),
                observable_groups=max(1, int(job.dqc_observable_groups_per_pub)),
            )
        )
    return tuple(pubs)


def _cap_dqc_pubs(jobs: list[JobSpec], *, seed: int) -> list[JobSpec]:
    for ordinal, job in enumerate(jobs):
        if not _has_dqc_execution(job):
            continue
        original = job.effective_dqc_pub_count()
        rng = random.Random(seed * 1_000_003 + int(job.job_id) * 17 + ordinal * 31)
        capped = rng.randint(QEC_LADDER_DQC_CIRCUIT_MIN, QEC_LADDER_DQC_CIRCUIT_MAX)
        pubs = _materialize_dqc_pubs(job, capped, seed=seed, ordinal=ordinal)
        job.dqc_num_circuits = capped
        job.dqc_pub_count = capped
        job.dqc_pubs = pubs
        job.dqc_shots_per_pub = pubs[0].shots
        job.dqc_shots = pubs[0].shots
        job.dqc_circuit_len_us = pubs[0].protected_lifetime_us
        job.meta = dict(job.meta)
        job.meta.setdefault("qec_ladder_original_dqc_pub_count", original)
        if "vqe_gradient_evals_per_update" in job.meta:
            job.meta.setdefault(
                "qec_ladder_original_vqe_gradient_evals_per_update",
                int(job.meta["vqe_gradient_evals_per_update"]),
            )
            job.meta["vqe_gradient_evals_per_update"] = capped
        job.meta["qec_ladder_dqc_pub_count_sample"] = {
            "min": QEC_LADDER_DQC_CIRCUIT_MIN,
            "max": QEC_LADDER_DQC_CIRCUIT_MAX,
            "selected": capped,
        }
    return jobs


def _scaled_int_sample(
    rng: random.Random,
    bounds: tuple[int, int],
    scale: float,
) -> int:
    low, high = bounds
    sampled = low if low == high else rng.randint(low, high)
    return 0 if sampled == 0 else max(1, round(sampled * scale))


def _scaled_float_sample(
    rng: random.Random,
    bounds: tuple[float, float],
    scale: float,
) -> float:
    low, high = bounds
    sampled = low if low == high else rng.uniform(low, high)
    return max(0.0, float(sampled) * scale)


__all__ = [
    "QEC_LADDER_DQC_CIRCUIT_MAX",
    "QEC_LADDER_DQC_CIRCUIT_MIN",
    "QEC_LADDER_DQC_REP_DELAY_S",
    "SUMMARY_TIME_ABS_TOL",
    "assert_qec_runtime_summary_matches",
    "qec_workload_ladder_config",
    "qec_workload_ladder_graph",
    "qec_workload_ladder_jobs",
    "run_qec_case",
    "scheduler_execution",
]
