from __future__ import annotations

import copy
import dataclasses
import math
import os
import random
import time

import pytest

from hybridqc.hcu.links import HCUEdge
from hybridqc.simulator.engine import FIFOPolicy, SimConfig, run_policy_once
from hybridqc.subroutines.compilation import CompilationConfig
from hybridqc.subroutines.circuit_cutting import CircuitCuttingConfig
from hybridqc.hcu.runtime_profiles import ControlRuntimeModel, DWaveQAModel, IBMDQCModel
from hybridqc.subroutines.qec import qec_code_stats, qec_decode_time_s
from hybridqc.subroutines.qec import _DECODER_PROFILES
from hybridqc.subroutines.qec import QECConfig
from hybridqc.subroutines.qec import qec_calibrated_decode_estimate
from hybridqc.subroutines.qem import QEMConfig
from hybridqc.hcu.topology import make_default_hcu_graph
from hybridqc.hcu.topology import HCUCompleteGraph
from hybridqc.simulator.workloads.spec import DQCPubSpec, JobSpec
from hybridqc.simulator.workloads.profiles import DQC_ONLY_PIPELINE, FULL_PIPELINE
from hybridqc.simulator.workloads.profiles import PES_VQE_CYCLE
from hybridqc.simulator.workloads.profiles import (
    WORKLOAD_PROFILES,
    list_profiled_workloads,
    make_mixed_workload_jobs,
    make_workload_jobs,
)
from hybridqc.native import (
    build_native_config,
    native_available,
    normalize_qec_config,
    normalize_jobs,
    normalize_jobs_native,
    prepare_inputs,
    prepare_inputs_from_jobs,
    simulate_once,
)
from hybridqc.native.fallback import simulate_once as simulate_once_fallback
from hybridqc.native.schema_ids import BASE_ID, STAGE_ID, base_node_name

TRACE_TIME_ABS_TOL = 5e-12
SUMMARY_TIME_ABS_TOL = 5e-12
TRACE_TIME_GRID_HZ = 1_000_000_000_000


def test_native_qec_config_preserves_future_stage_scale_knobs() -> None:
    qec = QECConfig(
        enabled=True,
        decode_scale=0.1,
        transfer_scale=0.2,
        controller_scale=0.3,
    )
    native = normalize_qec_config(qec)
    assert native.decode_scale == pytest.approx(0.1)
    assert native.transfer_scale == pytest.approx(0.2)
    assert native.controller_scale == pytest.approx(0.3)


def _interval_qec_jobs(n: int = 1) -> list[JobSpec]:
    return [
        JobSpec(
            job_id=i + 1,
            pipeline=("DQC",),
            dqc_num_circuits=1,
            dqc_shots=1,
            dqc_circuit_len_us=5.0,
            dqc_logical_qubits=4,
            arrive_time_s=0.0,
        )
        for i in range(n)
    ]


def _multi_circuit_qec_jobs(n: int = 1) -> list[JobSpec]:
    jobs = _interval_qec_jobs(n)
    for job in jobs:
        job.dqc_num_circuits = 4
    return jobs


def _dqc_pipeline_qec_jobs(n: int = 1) -> list[JobSpec]:
    return [
        JobSpec(
            job_id=i + 1,
            pipeline=DQC_ONLY_PIPELINE,
            dqc_num_circuits=1,
            dqc_shots=1,
            dqc_circuit_len_us=5.0,
            dqc_logical_qubits=4,
            arrive_time_s=0.0,
            t_pre_cpu_s=0.25e-6,
            t_transform_cpu_s=0.25e-6,
            t_post_cpu_s=0.25e-6,
            dqc_in_bytes=0,
            dqc_out_bytes=0,
        )
        for i in range(n)
    ]


def _interval_qec_config(
    executor: str,
    *,
    mode: str = "blocking",
    backlog_limit: int = 2,
    interval_scope: str = "stage",
    cycle_s: float = 1.0e-6,
    rounds: int = 0,
) -> QECConfig:
    return QECConfig(
        enabled=True,
        model="full_stage",
        mode=mode,
        full_stage_executor=executor,
        decoder="mwpm",
        decode_device="DQC_CTRL",
        code_family="surface_rotated",
        code_distance=3,
        rounds=rounds,
        cycle_s=cycle_s,
        interval_scope=interval_scope,
        ctrl_readout_s=0.15e-6,
        decode_s=0.25e-6,
        ctrl_apply_s=0.10e-6,
        syndrome_bytes=0,
        feedback_bytes=0,
        backlog_limit=backlog_limit,
    )


QEC_WORKLOAD_LADDER_EXPECTATIONS = [
    ("pipeline", 1, 1, 0, 0, 0, 0, 0, True),
    ("pipeline", 2, 2, 0, 0, 0, 0, 0, True),
    ("pipeline", 4, 4, 0, 0, 0, 0, 0, True),
    ("pipeline", 32, 32, 0, 0, 0, 0, 0, True),
    ("job_shop", 1, 1, 0, 0, 0, 0, 0, True),
    ("job_shop", 2, 2, 0, 0, 0, 0, 0, True),
    ("job_shop", 4, 4, 0, 0, 0, 0, 0, True),
    ("job_shop", 32, 32, 0, 0, 0, 0, 0, True),
    ("unit_commitment", 1, 1, 0, 0, 0, 0, 0, True),
    ("unit_commitment", 2, 2, 0, 0, 0, 0, 0, True),
    ("unit_commitment", 4, 4, 0, 0, 0, 0, 0, True),
    ("unit_commitment", 32, 32, 0, 0, 0, 0, 0, True),
    ("vqe", 1, 16, 0, 0, 0, 0, 0, True),
    ("vqe", 2, 42, 0, 0, 0, 0, 0, True),
    ("vqe", 4, 95, 0, 0, 0, 0, 0, True),
    ("vqe", 8, 206, 0, 0, 0, 0, 0, True),
    ("vqe", 16, 482, 0, 0, 0, 0, 0, True),
    ("vqe", 32, 958, 0, 0, 0, 0, 0, True),
    ("pes_vqe_cycle", 1, 1, 0, 0, 0, 0, 0, True),
    ("pes_vqe_cycle", 2, 2, 0, 0, 0, 0, 0, True),
    ("pes_vqe_cycle", 4, 4, 0, 0, 0, 0, 0, True),
    ("pes_vqe_cycle", 32, 32, 0, 0, 0, 0, 0, True),
    ("mixed", 1, 27, 0, 0, 0, 0, 0, True),
    ("mixed", 2, 56, 0, 0, 0, 0, 0, True),
    ("mixed", 4, 137, 0, 0, 0, 0, 0, True),
    ("mixed", 8, 238, 0, 0, 0, 0, 0, True),
    ("mixed", 16, 480, 0, 0, 0, 0, 0, True),
    ("mixed", 32, 1024, 0, 0, 0, 0, 0, True),
]

QEC_HIGH_N_WORKLOAD_EXPECTATIONS = [
    ("vqe", 64, 1835),
    ("mixed", 64, 2034),
]

QEC_SCALE_ONE_SPEED_WORKLOADS = [
    "pipeline",
    "job_shop",
    "unit_commitment",
    "vqe",
    "mixed",
]

QEC_LADDER_DQC_CIRCUIT_MIN = 5
QEC_LADDER_DQC_CIRCUIT_MAX = 10
QEC_LADDER_DQC_REP_DELAY_S = 250.0e-6


def _has_dqc_execution(job: JobSpec) -> bool:
    pipeline = job.pipeline or ()
    return "DQC" in pipeline and job.effective_dqc_pub_count() > 0


def _qec_ladder_circuit_count(job: JobSpec, ordinal: int, *, seed: int) -> int:
    rng = random.Random(
        int(seed) * 1_000_003 + int(job.job_id) * 17 + int(ordinal) * 31
    )
    return rng.randint(QEC_LADDER_DQC_CIRCUIT_MIN, QEC_LADDER_DQC_CIRCUIT_MAX)


def _qec_ladder_scaled_int_sample(
    rng: random.Random,
    bounds: tuple[int, int],
    scale: float,
) -> int:
    lo, hi = bounds
    sampled = lo if lo == hi else rng.randint(lo, hi)
    if sampled == 0:
        return 0
    return max(1, int(round(sampled * scale)))


def _qec_ladder_scaled_float_sample(
    rng: random.Random,
    bounds: tuple[float, float],
    scale: float,
) -> float:
    lo, hi = bounds
    sampled = lo if lo == hi else rng.uniform(lo, hi)
    return max(0.0, float(sampled) * scale)


def _qec_ladder_materialize_dqc_pubs(
    job: JobSpec,
    pub_count: int,
    *,
    seed: int,
    ordinal: int,
) -> tuple[DQCPubSpec, ...]:
    rng = random.Random(
        int(seed) * 2_000_003 + int(job.job_id) * 37 + int(ordinal) * 101
    )
    scale = float(job.meta.get("workload_scale", 1.0))
    profile = WORKLOAD_PROFILES.get(str(job.workload))
    pubs: list[DQCPubSpec] = []
    for pub_idx in range(pub_count):
        if profile is None:
            shots = max(1, int(job.dqc_shots))
            protected_lifetime_us = max(0.0, float(job.dqc_circuit_len_us))
        else:
            shots = _qec_ladder_scaled_int_sample(rng, profile.dqc_shots, scale)
            protected_lifetime_us = _qec_ladder_scaled_float_sample(
                rng,
                profile.dqc_circuit_len_us,
                scale,
            )
        pubs.append(
            DQCPubSpec(
                pub_id=f"{job.workload}-{job.job_id}-pub-{pub_idx}",
                protected_lifetime_us=protected_lifetime_us,
                shots=shots,
                readout_reset_s=QEC_LADDER_DQC_REP_DELAY_S,
                parameter_bindings=max(1, int(job.dqc_parameter_bindings_per_pub)),
                observable_groups=max(1, int(job.dqc_observable_groups_per_pub)),
            )
        )
    return tuple(pubs)


def _cap_qec_ladder_dqc_circuits(
    jobs: list[JobSpec],
    *,
    seed: int,
) -> list[JobSpec]:
    """Keep explicit QEC parity rows tractable without changing stage structure."""
    for ordinal, job in enumerate(jobs):
        if not _has_dqc_execution(job):
            continue
        original = job.effective_dqc_pub_count()
        capped = _qec_ladder_circuit_count(job, ordinal, seed=seed)
        pubs = _qec_ladder_materialize_dqc_pubs(
            job,
            capped,
            seed=seed,
            ordinal=ordinal,
        )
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


def test_qec_workload_ladder_materializes_sampled_dqc_pubs() -> None:
    jobs = _qec_workload_ladder_jobs("mixed", 1, workload_scale=1.0)
    dqc_jobs = [job for job in jobs if _has_dqc_execution(job)]
    assert dqc_jobs
    for job in dqc_jobs:
        assert job.dqc_pubs is not None
        assert QEC_LADDER_DQC_CIRCUIT_MIN <= len(job.dqc_pubs) <= QEC_LADDER_DQC_CIRCUIT_MAX
        assert job.dqc_pub_count == len(job.dqc_pubs)
        assert job.dqc_num_circuits == len(job.dqc_pubs)
        assert job.dqc_shots_per_pub == job.dqc_pubs[0].shots
        assert job.dqc_shots == job.dqc_pubs[0].shots
        assert all(pub.protected_lifetime_us > 0.0 for pub in job.dqc_pubs)
        assert all(pub.shots >= 1 for pub in job.dqc_pubs)
        assert job.meta["qec_ladder_dqc_pub_count_sample"]["selected"] == len(job.dqc_pubs)


def test_native_interval_qec_protects_only_active_dqc_execution_time() -> None:
    jobs = _qec_workload_ladder_jobs("pipeline", 1, workload_scale=1.0)
    qec = _qec_workload_ladder_config("explicit")
    cfg, native_jobs = _build_case(
        copy.deepcopy(jobs),
        qec=qec,
        compilation=CompilationConfig(enabled=False),
        cutting=CircuitCuttingConfig(enabled=False),
        qem=QEMConfig(enabled=False),
    )
    native_job = native_jobs[0]
    dqc_tasks = [task for task in native_job.tasks if task.stage == "DQC"]
    assert len(dqc_tasks) == 1

    active_dqc_s = sum(task.duration_s for task in dqc_tasks)
    non_dqc_s = sum(task.duration_s for task in native_job.tasks if task.stage != "DQC")
    metadata_active_s = float(native_job.meta["dqc_active_exec_total_s"])
    assert metadata_active_s == pytest.approx(active_dqc_s, rel=0.0, abs=SUMMARY_TIME_ABS_TOL)
    assert non_dqc_s > 0.0

    ctrl_stage = next(task for task in native_job.tasks if task.stage == "DQC_CTRL_STAGE")
    assert float(ctrl_stage.meta["dqc_batch_pred_s"]) > metadata_active_s
    assert ctrl_stage.duration_s < metadata_active_s

    expected_rounds = max(1, math.ceil(metadata_active_s / qec.cycle_s))
    expected_if_wrongly_protecting_everything = max(
        1,
        math.ceil((metadata_active_s + non_dqc_s) / qec.cycle_s),
    )
    assert expected_rounds < expected_if_wrongly_protecting_everything

    prepared = prepare_inputs(cfg, native_jobs)
    summary = simulate_once(
        cfg,
        native_jobs,
        allow_python_fallback=False,
        prepared_inputs=prepared,
    )
    assert summary.qec_debug_counters["qec_segments_explicit"] == len(dqc_tasks)
    assert summary.qec_debug_counters["qec_rounds_total"] == expected_rounds


def _pes_vqe_cycle_jobs(n_jobs: int) -> list[JobSpec]:
    return [
        JobSpec(
            job_id=i + 1,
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
        for i in range(n_jobs)
    ]


def _qec_workload_ladder_jobs(
    workload_name: str,
    n_jobs: int,
    *,
    workload_scale: float = 0.001,
) -> list[JobSpec]:
    if workload_name == "pes_vqe_cycle":
        return _cap_qec_ladder_dqc_circuits(
            _pes_vqe_cycle_jobs(n_jobs),
            seed=23,
        )
    if workload_name == "mixed":
        workload_names = ["pipeline", "job_shop", "unit_commitment", "vqe"]
        return _cap_qec_ladder_dqc_circuits(
            make_mixed_workload_jobs(
                workload_names,
                jobs_per_workload=n_jobs,
                seed=17,
                arrivals=[0.0 for _ in range(len(workload_names) * n_jobs)],
                workload_scale=workload_scale,
            ),
            seed=17,
        )
    return _cap_qec_ladder_dqc_circuits(
        make_workload_jobs(
            workload_name,
            n_jobs,
            seed=11,
            arrivals=[0.0 for _ in range(n_jobs)],
            workload_scale=workload_scale,
        ),
        seed=11,
    )


def _qec_workload_ladder_config(executor: str) -> QECConfig:
    return _real_interval_qec_config(
        executor,
        interval_scope="stage",
        backlog_limit=1,
        decode_device="GPU",
        syndrome_bytes=1024,
        feedback_bytes=256,
    )


def _real_interval_qec_config(
    executor: str = "explicit",
    *,
    interval_scope: str,
    interval_batch_executions: int = 1,
    backlog_limit: int = 1_000_000_000,
    decode_device: str = "DQC_CTRL",
    decoder: str = "mwpm",
    code_family: str = "surface_rotated",
    code_distance: int = 3,
    ctrl_readout_s: float = 0.15e-6,
    decode_s: float = 0.25e-6,
    ctrl_apply_s: float = 0.10e-6,
    syndrome_bytes: int = 0,
    feedback_bytes: int = 0,
) -> QECConfig:
    return QECConfig(
        enabled=True,
        model="full_stage",
        mode="pipelined",
        full_stage_executor=executor,
        decoder=decoder,
        decode_device=decode_device,
        code_family=code_family,
        code_distance=code_distance,
        rounds=0,
        cycle_s=1.1e-6,
        interval_scope=interval_scope,
        interval_batch_executions=interval_batch_executions,
        ctrl_readout_s=ctrl_readout_s,
        decode_s=decode_s,
        ctrl_apply_s=ctrl_apply_s,
        syndrome_bytes=syndrome_bytes,
        feedback_bytes=feedback_bytes,
        backlog_limit=backlog_limit,
    )


def _run_rust_interval_case(
    jobs: list[JobSpec],
    qec: QECConfig,
    *,
    graph: HCUCompleteGraph | None = None,
    sim_cfg: SimConfig | None = None,
):
    cfg, native_jobs = _build_case(
        copy.deepcopy(jobs),
        qec=qec,
        compilation=CompilationConfig(enabled=False),
        cutting=CircuitCuttingConfig(enabled=False),
        qem=QEMConfig(enabled=False),
        graph=graph,
        sim_cfg=sim_cfg,
    )
    prepared = prepare_inputs(cfg, native_jobs)
    return simulate_once(cfg, native_jobs, allow_python_fallback=False, prepared_inputs=prepared)


def _run_rust_interval_case_with_subroutines(
    jobs: list[JobSpec],
    qec: QECConfig,
    *,
    compilation: CompilationConfig | None = None,
    cutting: CircuitCuttingConfig | None = None,
    qem: QEMConfig | None = None,
    graph: HCUCompleteGraph | None = None,
):
    cfg, native_jobs = _build_case(
        copy.deepcopy(jobs),
        qec=qec,
        compilation=compilation or CompilationConfig(enabled=False),
        cutting=cutting or CircuitCuttingConfig(enabled=False),
        qem=qem or QEMConfig(enabled=False),
        graph=graph,
    )
    prepared = prepare_inputs(cfg, native_jobs)
    return simulate_once(cfg, native_jobs, allow_python_fallback=False, prepared_inputs=prepared)


def _with_policy(cfg, name: str, params: dict | None = None):
    return dataclasses.replace(
        cfg,
        policy=dataclasses.replace(cfg.policy, name=name, params=params or {}),
    )

def _build_case(
    jobs: list[JobSpec],
    *,
    qec: QECConfig,
    compilation: CompilationConfig,
    cutting: CircuitCuttingConfig,
    qem: QEMConfig,
    graph: HCUCompleteGraph | None = None,
    sim_cfg: SimConfig | None = None,
):
    graph = graph or make_default_hcu_graph(cpu_num_devices=2, gpu_num_devices=1)
    qa_model = DWaveQAModel()
    dqc_model = IBMDQCModel(subjob_overhead_s=0.05)
    sim_cfg = sim_cfg or SimConfig(seed=3)
    policy = FIFOPolicy()
    cfg = build_native_config(
        graph=graph,
        sim_cfg=sim_cfg,
        policy=policy,
        qa_model=qa_model,
        dqc_model=dqc_model,
        control_runtime=ControlRuntimeModel(),
        compilation_cfg=compilation,
        qem_cfg=qem,
        cutting_cfg=cutting,
        qec_cfg=qec,
    )
    native_jobs = normalize_jobs(
        jobs,
        graph=graph,
        qa_model=qa_model,
        dqc_model=dqc_model,
        control_runtime=ControlRuntimeModel(),
        compilation_cfg=compilation,
        qem_cfg=qem,
        cutting_cfg=cutting,
        qec_cfg=qec,
        policy=policy,
        sim_seed=3,
    )
    return cfg, native_jobs


def _graph_with_qpu_link() -> HCUCompleteGraph:
    graph = make_default_hcu_graph(cpu_num_devices=2, gpu_num_devices=1)
    edges = dict(graph.edges)
    edges[("QA", "DQC")] = HCUEdge(src="QA", dst="DQC", latency_s=3.84e-6, bandwidth_Bps=50.0e9)
    edges[("DQC", "QA")] = HCUEdge(src="DQC", dst="QA", latency_s=3.84e-6, bandwidth_Bps=50.0e9)
    return HCUCompleteGraph(nodes=graph.nodes, edges=edges)


def test_rust_runtime_matches_python_fallback_baseline() -> None:
    if not native_available():
        return
    jobs = [JobSpec(job_id=i + 1, pipeline=FULL_PIPELINE, arrive_time_s=0.0) for i in range(8)]
    cfg, native_jobs = _build_case(
        jobs,
        qec=QECConfig(enabled=False),
        compilation=CompilationConfig(enabled=False),
        cutting=CircuitCuttingConfig(enabled=False),
        qem=QEMConfig(enabled=False),
    )
    py = simulate_once_fallback(cfg, native_jobs)
    rs = simulate_once(cfg, native_jobs, allow_python_fallback=False)
    assert rs.total_time_s == pytest.approx(py.total_time_s, rel=0.0, abs=1e-12)
    assert rs.makespan_mean_s == pytest.approx(py.makespan_mean_s, rel=0.0, abs=1e-12)
    assert rs.makespan_p95_s == pytest.approx(py.makespan_p95_s, rel=0.0, abs=1e-12)


def test_rust_qec_derives_stage_interval_when_python_qec_timing_meta_missing() -> None:
    if not native_available():
        return
    jobs = _interval_qec_jobs(1)
    qec = _real_interval_qec_config(interval_scope="stage")
    cfg, native_jobs = _build_case(
        copy.deepcopy(jobs),
        qec=qec,
        compilation=CompilationConfig(enabled=False),
        cutting=CircuitCuttingConfig(enabled=False),
        qem=QEMConfig(enabled=False),
    )
    for key in (
        "qec_active_exec_total_s",
        "qec_protected_interval_s",
        "qec_decode_first_s",
        "qec_decode_steady_s",
    ):
        assert key not in native_jobs[0].meta
        native_jobs[0].meta.pop(key, None)

    result = simulate_once(
        cfg,
        native_jobs,
        allow_python_fallback=False,
        prepared_inputs=prepare_inputs(cfg, native_jobs),
    )

    assert result.jobs_completed == 1
    assert result.qec_final_apply_s
    assert result.qec_debug_counters["qec_canonical_segments_explicit"] > 0


@pytest.mark.parametrize(
    ("interval_scope", "canonical_scope"),
    [
        ("pub", "pub"),
        ("circuit", "pub"),
        ("pub_group", "pub_group"),
        ("batch", "pub_group"),
        ("stage", "stage"),
    ],
)
def test_rust_qec_derives_interval_scope_from_config_when_qec_meta_missing(
    interval_scope: str,
    canonical_scope: str,
) -> None:
    if not native_available():
        return
    jobs = _interval_qec_jobs(1)
    qec = _real_interval_qec_config(
        interval_scope=interval_scope,
        interval_batch_executions=4,
    )
    cfg, native_jobs = _build_case(
        copy.deepcopy(jobs),
        qec=qec,
        compilation=CompilationConfig(enabled=False),
        cutting=CircuitCuttingConfig(enabled=False),
        qem=QEMConfig(enabled=False),
    )
    for key in (
        "qec_active_exec_total_s",
        "qec_protected_interval_s",
        "qec_decode_first_s",
        "qec_decode_steady_s",
        "qec_interval_scope",
    ):
        assert key not in native_jobs[0].meta
        native_jobs[0].meta.pop(key, None)

    result = simulate_once(
        cfg,
        native_jobs,
        allow_python_fallback=False,
        prepared_inputs=prepare_inputs(cfg, native_jobs),
    )

    assert result.jobs_completed == 1
    assert result.qec_debug_counters[f"qec_canonical_scope_{canonical_scope}"] > 0
    assert result.qec_final_apply_s


def test_rust_qec_derives_payload_bytes_from_config_when_qec_meta_missing() -> None:
    if not native_available():
        return
    jobs = _interval_qec_jobs(1)
    qec = _real_interval_qec_config(
        interval_scope="pub",
        decode_device="GPU",
        syndrome_bytes=0,
        feedback_bytes=0,
    )
    cfg, native_jobs = _build_case(
        copy.deepcopy(jobs),
        qec=qec,
        compilation=CompilationConfig(enabled=False),
        cutting=CircuitCuttingConfig(enabled=False),
        qem=QEMConfig(enabled=False),
    )
    for key in ("qec_syndrome_bytes", "qec_feedback_bytes"):
        assert key not in native_jobs[0].meta
        native_jobs[0].meta.pop(key, None)

    result = simulate_once(
        cfg,
        native_jobs,
        allow_python_fallback=False,
        prepared_inputs=prepare_inputs(cfg, native_jobs),
    )

    assert result.jobs_completed == 1
    assert result.qec_debug_counters["qec_canonical_case_split"] > 0
    assert result.qec_debug_counters["qec_canonical_syndrome_bytes_total"] > 0
    assert result.qec_debug_counters["qec_canonical_feedback_bytes_total"] > 0


def test_rust_qec_derives_decode_timing_from_native_config_when_qec_meta_missing() -> None:
    if not native_available():
        return
    jobs = _interval_qec_jobs(1)
    qec = _real_interval_qec_config(
        interval_scope="pub",
        decode_s=1e-6,
        decoder="neural_gnn",
        code_family="surface_rotated",
        code_distance=11,
    )
    cfg, native_jobs = _build_case(
        copy.deepcopy(jobs),
        qec=qec,
        compilation=CompilationConfig(enabled=False),
        cutting=CircuitCuttingConfig(enabled=False),
        qem=QEMConfig(enabled=False),
    )
    for key in ("qec_decode_first_s", "qec_decode_steady_s"):
        assert key not in native_jobs[0].meta
        native_jobs[0].meta.pop(key, None)

    result = simulate_once(
        cfg,
        native_jobs,
        allow_python_fallback=False,
        prepared_inputs=prepare_inputs(cfg, native_jobs),
    )

    assert result.jobs_completed == 1
    assert result.stage_service_time_s["QEC_DECODE"] > 1e-6
    assert result.qec_final_apply_s


def _use_synthetic_profile(qec, monkeypatch):
    import hybridqc.subroutines.qec as calibration

    qec.machine_provider = "example"
    qec.allocation_profile = "unit"
    qec.calibration_version = "custom"
    qec.decoder_provider = "example_gpu"
    qec.decoder_backend = "example_mwpm"
    key = calibration.QECCalibrationKey(
        "example", "unit", "surface_rotated", "mwpm",
        "example_gpu", "example_mwpm", "gpu",
    )
    model = calibration.QECPowerLawCalibration(intercept_s=2e-6, rounds_exp=1.0)
    monkeypatch.setitem(calibration._CALIBRATED_DECODER_MODELS, key, model)


def test_python_native_lowering_carries_qec_calibration_profile_selectors(monkeypatch) -> None:
    jobs = _interval_qec_jobs(1)
    qec = _real_interval_qec_config(
        interval_scope="pub",
        decoder="mwpm",
        decode_device="GPU",
        code_family="surface_rotated",
        code_distance=7,
    )
    qec.rounds = 14
    qec.decode_batch_syndromes = 16
    qec.physical_error = 0.001
    _use_synthetic_profile(qec, monkeypatch)
    cfg, _native_jobs = _build_case(
        copy.deepcopy(jobs),
        qec=qec,
        compilation=CompilationConfig(enabled=False),
        cutting=CircuitCuttingConfig(enabled=False),
        qem=QEMConfig(enabled=False),
    )

    native_qec = cfg.runtime.qec

    assert native_qec.machine_provider == "example"
    assert native_qec.allocation_profile == "unit"
    assert native_qec.decoder_provider == "example_gpu"
    assert native_qec.decoder_backend == "example_mwpm"
    assert native_qec.physical_error == pytest.approx(0.001)
    assert native_qec.calibrated_decode_intercept_s > 0.0
    assert native_qec.calibrated_decode_source == "user"


def test_rust_qec_uses_calibrated_decoder_profile_when_qec_meta_missing(monkeypatch) -> None:
    if not native_available():
        return
    jobs = _interval_qec_jobs(1)
    qec = _real_interval_qec_config(
        interval_scope="pub",
        decode_s=1e-9,
        decoder="mwpm",
        decode_device="GPU",
        code_family="surface_rotated",
        code_distance=7,
    )
    qec.rounds = 14
    qec.decode_batch_syndromes = 16
    qec.physical_error = 0.001
    _use_synthetic_profile(qec, monkeypatch)
    expected = qec_calibrated_decode_estimate(
        JobSpec(job_id=99, dqc_logical_qubits=4),
        qec,
        track_state=False,
    )
    assert expected is not None
    cfg, native_jobs = _build_case(
        copy.deepcopy(jobs),
        qec=qec,
        compilation=CompilationConfig(enabled=False),
        cutting=CircuitCuttingConfig(enabled=False),
        qem=QEMConfig(enabled=False),
    )
    for key in ("qec_decode_first_s", "qec_decode_steady_s"):
        assert key not in native_jobs[0].meta
        native_jobs[0].meta.pop(key, None)

    result = simulate_once(
        cfg,
        native_jobs,
        allow_python_fallback=False,
        prepared_inputs=prepare_inputs(cfg, native_jobs),
    )

    assert result.jobs_completed == 1
    decode_count = result.stage_count["QEC_DECODE"]
    per_decode_s = result.stage_service_time_s["QEC_DECODE"] / decode_count
    assert per_decode_s == pytest.approx(
        expected.calibrated_decode_s,
        rel=0.0,
        abs=1e-9,
    )


def test_python_native_lowering_is_deterministic_and_typed_for_profile_corpus() -> None:
    graph = make_default_hcu_graph(cpu_num_devices=2, gpu_num_devices=1)
    qa_model = DWaveQAModel()
    dqc_model = IBMDQCModel(subjob_overhead_s=0.05)
    control_runtime = ControlRuntimeModel()
    policy = FIFOPolicy()
    sim_cfg = SimConfig(seed=5)
    compilation = CompilationConfig(enabled=False)
    cutting = CircuitCuttingConfig(enabled=False)
    qem = QEMConfig(enabled=False)
    qec = QECConfig(enabled=False)

    for workload in list_profiled_workloads():
        jobs_a = make_workload_jobs(workload, 2, seed=19)
        jobs_b = make_workload_jobs(workload, 2, seed=19)
        native_a = normalize_jobs(
            copy.deepcopy(jobs_a),
            graph=graph,
            qa_model=qa_model,
            dqc_model=dqc_model,
            control_runtime=control_runtime,
            compilation_cfg=compilation,
            qem_cfg=qem,
            cutting_cfg=cutting,
            qec_cfg=qec,
            policy=policy,
            sim_seed=sim_cfg.seed,
        )
        native_b = normalize_jobs(
            copy.deepcopy(jobs_b),
            graph=graph,
            qa_model=qa_model,
            dqc_model=dqc_model,
            control_runtime=control_runtime,
            compilation_cfg=compilation,
            qem_cfg=qem,
            cutting_cfg=cutting,
            qec_cfg=qec,
            policy=policy,
            sim_seed=sim_cfg.seed,
        )

        assert [job.to_dict() for job in native_a] == [job.to_dict() for job in native_b], workload
        for job in native_a:
            for task in job.tasks:
                if task.stage in STAGE_ID:
                    assert task.stage_id == STAGE_ID[task.stage], (workload, task)
                base = base_node_name(task.device)
                if base in BASE_ID:
                    assert task.device_base_id == BASE_ID[base], (workload, task)
                if task.stage in {"QA", "DQC", "DQC_CTRL_STAGE", "DQC_CTRL_READOUT"}:
                    assert task.stage_id > 0, (workload, task)
                    assert task.device_base_id > 0, (workload, task)


@pytest.mark.parametrize("decoder", sorted(_DECODER_PROFILES))
@pytest.mark.parametrize("scaled", [False, True], ids=["reference", "scaled"])
def test_generic_decoder_service_matches_python(decoder, scaled):
    """Check the native timing table without data from a calibrated device."""
    jobs = _interval_qec_jobs(1)
    cfg = _real_interval_qec_config(
        interval_scope="stage", decode_device="GPU", decoder=decoder, decode_s=4e-6,
    )
    cfg.rounds = 3
    cfg.decode_reference_distance = cfg.code_distance
    cfg.decode_reference_syndromes = qec_code_stats(jobs[0], cfg).checks
    if scaled:
        cfg.decode_reference_distance = 5
        cfg.decode_reference_syndromes = 48
        cfg.bp_iterations = 31
        cfg.bp_osd_order = 2
        cfg.window_rounds = 5
        cfg.parallel_windows = 2

    per_call = qec_decode_time_s(jobs[0], cfg, cfg.decode_s, track_state=False)
    result = _run_rust_interval_case(jobs, cfg)
    count = result.stage_count["QEC_DECODE"]
    assert count > 0
    actual = result.stage_service_time_s["QEC_DECODE"]
    # V1 reports aggregate service time rounded to the nearest 10 ns.
    assert actual == pytest.approx(count * per_call, abs=5e-9 + count * 1e-12, rel=0)


@pytest.mark.parametrize("overrides", [
    {},
    {"code_instances": 7},
    {"code_checks": 96},
    {"code_data_qubits": 8192},
    {"code_instances": 7, "code_checks": 96, "code_data_qubits": 8192},
])
def test_custom_geometry_controls_service_and_payloads(overrides):
    from hybridqc.native import normalize_qec_config
    from hybridqc.subroutines import qec

    jobs = _interval_qec_jobs(1)
    cfg = _real_interval_qec_config(interval_scope="stage", decode_device="GPU")
    cfg.rounds = 3
    cfg.decode_s = 4e-6
    cfg.syndrome_bits_per_check = 32
    cfg.feedback_bits_per_data_qubit = 32
    cfg.decode_reference_distance = cfg.code_distance
    cfg.decode_reference_syndromes = qec.qec_code_stats(jobs[0], cfg).checks
    for name, value in overrides.items():
        setattr(cfg, name, value)
    normalized = normalize_qec_config(cfg)
    for name in ("code_instances", "code_data_qubits", "code_checks"):
        assert getattr(normalized, name) == overrides.get(name, 0)

    expected = qec.qec_decode_time_s(jobs[0], cfg, cfg.decode_s, track_state=False)
    derived = _run_rust_interval_case(jobs, cfg)
    calls = derived.stage_count["QEC_DECODE"]
    assert calls > 0
    tolerance = 5e-9 + calls * 1e-12  # Aggregate service is rounded to 10 ns.
    assert derived.stage_service_time_s["QEC_DECODE"] == pytest.approx(
        calls * expected, abs=tolerance, rel=0,
    )

    # Explicit byte counts computed in Python must give the same transfer
    # service times as the native engine deriving bytes from the geometry.
    cfg.syndrome_bytes = qec.qec_syndrome_bytes(jobs[0], cfg)
    cfg.feedback_bytes = qec.qec_feedback_bytes(jobs[0], cfg)
    explicit = _run_rust_interval_case(jobs, cfg)
    for stage in ("QEC_SYNDROME_TX", "QEC_FEEDBACK_TX"):
        assert derived.stage_service_time_s[stage] > 0
        assert derived.stage_service_time_s[stage] == explicit.stage_service_time_s[stage]


def test_planar_geometry_counts_per_patch():
    from hybridqc.subroutines.qec import QECConfig, qec_code_stats

    job = _interval_qec_jobs(1)[0]
    for family, distance, data, checks in (
        ("surface_rotated", 3, 9, 8),
        ("surface_rotated", 5, 25, 24),
        ("surface_unrotated", 3, 13, 12),
        ("surface_unrotated", 5, 41, 40),
    ):
        cfg = QECConfig(code_family=family, code_distance=distance, code_instances=4)
        stats = qec_code_stats(job, cfg)
        assert (stats.data_qubits, stats.checks) == (4 * data, 4 * checks)
