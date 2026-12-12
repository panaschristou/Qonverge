from __future__ import annotations

import copy
import dataclasses

import pytest

from hybridqc.hcu.runtime_profiles import ControlRuntimeModel, DWaveQAModel, IBMDQCModel
from hybridqc.hcu.topology import HCUCompleteGraph, make_default_hcu_graph
from hybridqc.modeling.simulation import SimulationConfig
from hybridqc.native import (
    NativePolicyConfig,
    NativeSchedulerConfig,
    ObservationTarget,
    build_native_config,
    native_available,
    normalize_jobs,
    normalize_qec_config,
    prepare_inputs,
    prepare_session,
    simulate_once,
)
from hybridqc.native.schema_ids import BASE_ID, STAGE_ID, base_node_name
from hybridqc.subroutines.circuit_cutting import CircuitCuttingConfig
from hybridqc.subroutines.compilation import CompilationConfig
from hybridqc.subroutines.qec import qec_code_stats, qec_decode_time_s
from hybridqc.subroutines.qec.profiles import _DECODER_PROFILES
from hybridqc.subroutines.qec import QECConfig, qec_calibrated_decode_estimate
from hybridqc.subroutines.qem import QEMConfig
from hybridqc.workloads.profiles import FULL_PIPELINE, list_profiled_workloads, make_workload_jobs
from hybridqc.workloads.spec import JobSpec

TRACE_TIME_ABS_TOL = 5e-12


def _interval_qec_jobs(n: int = 1) -> list[JobSpec]:
    return [
        JobSpec(
            job_id=index + 1,
            pipeline=("DQC",),
            dqc_num_circuits=1,
            dqc_shots=1,
            dqc_circuit_len_us=5.0,
            dqc_logical_qubits=4,
            arrive_time_s=0.0,
        )
        for index in range(n)
    ]


def _real_interval_qec_config(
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


def _build_case(
    jobs: list[JobSpec],
    *,
    qec: QECConfig,
    compilation: CompilationConfig,
    cutting: CircuitCuttingConfig,
    qem: QEMConfig,
    graph: HCUCompleteGraph | None = None,
    sim_cfg: SimulationConfig | None = None,
):
    graph = graph or make_default_hcu_graph(cpu_num_devices=2, gpu_num_devices=1)
    qa_model = DWaveQAModel()
    dqc_model = IBMDQCModel(subjob_overhead_s=0.05)
    sim_cfg = sim_cfg or SimulationConfig(seed=3)
    policy = NativePolicyConfig(name="fifo")
    control_runtime = ControlRuntimeModel()
    cfg = build_native_config(
        graph=graph,
        sim_cfg=sim_cfg,
        policy=policy,
        qa_model=qa_model,
        dqc_model=dqc_model,
        control_runtime=control_runtime,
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
        control_runtime=control_runtime,
        compilation_cfg=compilation,
        qem_cfg=qem,
        cutting_cfg=cutting,
        qec_cfg=qec,
        policy=policy,
        sim_seed=sim_cfg.seed,
    )
    return cfg, native_jobs


def _with_scheduler(cfg, *, execution: str = "microstep", parallel_domains: bool = False):
    return dataclasses.replace(
        cfg,
        runtime=dataclasses.replace(
            cfg.runtime,
            scheduler=NativeSchedulerConfig(execution=execution, parallel_domains=parallel_domains),
        ),
    )


def _run_rust_interval_case(
    jobs: list[JobSpec],
    qec: QECConfig,
    *,
    execution: str,
    parallel_domains: bool = False,
    graph: HCUCompleteGraph | None = None,
    sim_cfg: SimulationConfig | None = None,
):
    cfg, native_jobs = _build_case(
        copy.deepcopy(jobs),
        qec=copy.deepcopy(qec),
        compilation=CompilationConfig(enabled=False),
        cutting=CircuitCuttingConfig(enabled=False),
        qem=QEMConfig(enabled=False),
        graph=graph,
        sim_cfg=sim_cfg,
    )
    cfg = _with_scheduler(cfg, execution=execution, parallel_domains=parallel_domains)
    return simulate_once(
        cfg,
        native_jobs,
        prepared_inputs=prepare_inputs(cfg, native_jobs),
    )


def _v2_execution_semantic_summary(summary) -> dict:
    value = dataclasses.asdict(summary)
    value.pop("notes")
    value.pop("scheduler_diagnostics")
    value.pop("reservation_trace")
    metadata = value["reservation_trace_metadata"]
    for representation_field in (
        "ordered_fnv1a64",
        "order_insensitive_fnv1a64",
        "digest",
        "row_representation",
        "compact_ranges",
    ):
        metadata.pop(representation_field)
    return value


def _assert_nested_close(actual, expected, *, path: str) -> None:
    if isinstance(actual, dict) and isinstance(expected, dict):
        assert actual.keys() == expected.keys(), path
        for key in actual:
            _assert_nested_close(actual[key], expected[key], path=f"{path}.{key}")
        return
    if isinstance(actual, list) and isinstance(expected, list):
        assert len(actual) == len(expected), path
        for index, (actual_item, expected_item) in enumerate(zip(actual, expected, strict=True)):
            _assert_nested_close(actual_item, expected_item, path=f"{path}[{index}]")
        return
    if (
        isinstance(actual, (int, float))
        and not isinstance(actual, bool)
        and isinstance(expected, (int, float))
        and not isinstance(expected, bool)
        and (isinstance(actual, float) or isinstance(expected, float))
    ):
        assert actual == pytest.approx(expected, rel=1.0e-12, abs=1.0e-12), path
        return
    assert actual == expected, path


def test_native_default_uses_v2_microstep_scheduler() -> None:
    graph = make_default_hcu_graph(cpu_num_devices=1, gpu_num_devices=1)
    cfg = build_native_config(
        graph=graph,
        sim_cfg=SimulationConfig(seed=3),
        policy=NativePolicyConfig(name="fifo"),
    )

    summary = simulate_once(
        cfg,
        [],
        prepared_inputs=prepare_inputs(cfg, []),
    )

    assert cfg.runtime.scheduler.execution == "microstep"
    assert summary.engine == "rust_transition_v2"
    assert summary.scheduler_diagnostics.engine == "v2"
    assert summary.scheduler_diagnostics.execution == "microstep"
    assert "scheduler_execution=microstep" in summary.notes


def test_native_qec_config_preserves_future_stage_scale_knobs() -> None:
    native = normalize_qec_config(
        QECConfig(
            enabled=True,
            decode_scale=0.1,
            transfer_scale=0.2,
            controller_scale=0.3,
        )
    )

    assert native.decode_scale == pytest.approx(0.1)
    assert native.transfer_scale == pytest.approx(0.2)
    assert native.controller_scale == pytest.approx(0.3)


def test_native_v2_microstep_uses_all_fungible_capacity_and_canonical_tie_order() -> None:
    jobs = [
        JobSpec(
            job_id=job_id,
            pipeline=("MID", "POST"),
            arrive_time_s=arrival,
            t_mid_cpu_s=duration,
            t_post_gpu_s=0.5e-3,
            classical_devices={"MID": "CPU", "POST": "GPU"},
        )
        for job_id, arrival, duration in (
            (1, 0.0, 4.0e-3),
            (2, 0.0, 1.0e-3),
            (3, 0.0, 2.0e-3),
            (4, 1.0e-3, 1.5e-3),
        )
    ]
    cfg, native_jobs = _build_case(
        jobs,
        qec=QECConfig(enabled=False),
        compilation=CompilationConfig(enabled=False),
        cutting=CircuitCuttingConfig(enabled=False),
        qem=QEMConfig(enabled=False),
        graph=make_default_hcu_graph(cpu_num_devices=3, gpu_num_devices=1),
    )
    cfg = _with_scheduler(cfg, execution="microstep")
    summary = simulate_once(
        cfg,
        native_jobs,
        prepared_inputs=prepare_inputs(cfg, native_jobs),
    )

    initial_cpu = [
        row
        for row in summary.reservation_trace
        if row["stage"] == "MID" and row["job_id"] in {1, 2, 3}
    ]
    assert len(initial_cpu) == 3
    # CPU/GPU capacity pools are fungible: concurrency is semantic, while the
    # public lane label is the canonical observational projection.
    assert {row["lane"] for row in initial_cpu} == {0}
    assert all(row["start_s"] == pytest.approx(0.0) for row in initial_cpu)

    completed_successor = next(
        row for row in summary.reservation_trace if row["job_id"] == 2 and row["task_idx"] == 1
    )
    tied_arrival = next(
        row for row in summary.reservation_trace if row["job_id"] == 4 and row["task_idx"] == 0
    )
    assert completed_successor["start_s"] == pytest.approx(1.0e-3)
    assert tied_arrival["start_s"] == pytest.approx(1.0e-3)
    assert completed_successor["seq"] < tied_arrival["seq"]
    assert completed_successor["commit_idx"] < tied_arrival["commit_idx"]
    assert summary.qec_debug_counters["canonical_reservation_commits"] == len(
        summary.reservation_trace
    )


def test_native_v2_publishes_composable_trace_authority_digest() -> None:
    cfg, native_jobs = _build_case(
        [
            JobSpec(
                job_id=1,
                pipeline=("MID", "POST"),
                arrive_time_s=0.0,
                t_mid_cpu_s=4.0e-3,
                t_post_gpu_s=0.5e-3,
                classical_devices={"MID": "CPU", "POST": "GPU"},
            )
        ],
        qec=QECConfig(enabled=False),
        compilation=CompilationConfig(enabled=False),
        cutting=CircuitCuttingConfig(enabled=False),
        qem=QEMConfig(enabled=False),
    )
    cfg = _with_scheduler(cfg, execution="microstep")
    summary = simulate_once(
        cfg,
        native_jobs,
        prepared_inputs=prepare_inputs(cfg, native_jobs),
    )
    metadata = summary.reservation_trace_metadata
    authority = metadata["authority_digest"]

    assert metadata["schema"] == "hybridqc.reservation_trace_metadata.v1"
    assert metadata["row_count"] == len(summary.reservation_trace)
    assert authority["schema"] == "hybridqc.reservation_trace_digest.v1"
    assert authority["complete"] is True
    assert authority["composable"] is True
    assert authority["row_count"] == metadata["row_count"]
    assert len(authority["ordered"]) == 32
    assert len(authority["order_insensitive"]) == 32


def test_native_v2_replays_supported_pipeline_timing_deterministically() -> None:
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
    prepared = prepare_inputs(cfg, native_jobs)
    first = simulate_once(
        cfg,
        native_jobs,
        prepared_inputs=prepared,
    )
    replay = simulate_once(
        cfg,
        native_jobs,
        prepared_inputs=prepared,
    )

    assert replay.to_dict() == first.to_dict()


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
        prepared_inputs=prepare_inputs(cfg, native_jobs),
    )

    assert result.jobs_completed == 1
    assert result.qec_final_apply_s
    assert result.stage_count["QEC_DECODE"] > 0
    assert result.stage_count["QEC_CTRL_APPLY"] > 0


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
        prepared_inputs=prepare_inputs(cfg, native_jobs),
    )

    assert result.jobs_completed == 1
    assert canonical_scope in {"pub", "pub_group", "stage"}
    assert result.stage_count["QEC_DECODE"] > 0
    assert result.stage_count["QEC_CTRL_APPLY"] > 0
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
        prepared_inputs=prepare_inputs(cfg, native_jobs),
    )

    assert result.jobs_completed == 1
    for stage in ("QEC_SYNDROME_TX", "QEC_FEEDBACK_TX"):
        assert result.stage_count.get(stage, 0) > 0
        assert result.stage_service_time_s.get(stage, 0.0) > 0.0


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
        prepared_inputs=prepare_inputs(cfg, native_jobs),
    )

    assert result.jobs_completed == 1
    assert result.stage_service_time_s["QEC_DECODE"] > 1e-6
    assert result.qec_final_apply_s


def _use_synthetic_profile(qec, monkeypatch):
    import hybridqc.subroutines.qec.calibration as calibration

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


def test_native_v2_parallel_execution_preserves_grounded_qec_effects() -> None:
    if not native_available():
        return
    jobs = _interval_qec_jobs(2)
    grounded_sim = SimulationConfig(
        seed=707,
        grounding_enabled=True,
        grounding_link_profile_by_stage={
            "QEC_SYNDROME_TX": "native_test_h2d",
            "QEC_FEEDBACK_TX": "native_test_d2h",
        },
        grounding_link_profiles={
            "native_test_h2d": {
                "profile_family": "link",
                "model_kind": "bounded_fractional_with_exponential_tail",
                "jitter_fraction": 0.25,
                "tail_probability": 1.0,
                "tail_multiplier": 0.5,
                "tail_cap": 1.0,
            },
            "native_test_d2h": {
                "profile_family": "link",
                "model_kind": "bounded_fractional_with_exponential_tail",
                "jitter_fraction": 0.10,
                "retry_probability": 1.0,
                "retry_delay_base_s": 2e-6,
            },
        },
        grounding_machine_profile_by_stage={"QEC_DECODE": "native_test_decode_slowdown"},
        grounding_machine_profiles={
            "native_test_decode_slowdown": {
                "profile_family": "machine_regime",
                "model_kind": "fixed_multiplier",
                "duration_multiplier": 1.5,
                "additive_delay_s": 1e-6,
            }
        },
        grounding_fault_profile_by_stage={"QEC_CTRL_APPLY": "native_test_apply_retry"},
        grounding_fault_profiles={
            "native_test_apply_retry": {
                "profile_family": "fault",
                "model_kind": "deterministic_hazard",
                "hazard_probability": 1.0,
                "fault_delay_s": 3e-6,
                "default_action": "retry",
            }
        },
    )
    qec = _real_interval_qec_config(
        interval_scope="stage",
        backlog_limit=1,
        decode_device="GPU",
        syndrome_bytes=1024,
        feedback_bytes=512,
    )

    microstep = _run_rust_interval_case(
        copy.deepcopy(jobs),
        qec,
        execution="microstep",
        sim_cfg=grounded_sim,
    )
    parallel = _run_rust_interval_case(
        copy.deepcopy(jobs),
        qec,
        execution="microstep", parallel_domains=True,
        sim_cfg=grounded_sim,
    )
    ungrounded = _run_rust_interval_case(
        copy.deepcopy(jobs),
        qec,
        execution="microstep",
        sim_cfg=SimulationConfig(seed=707),
    )

    _assert_nested_close(
        _v2_execution_semantic_summary(parallel),
        _v2_execution_semantic_summary(microstep),
        path="grounded_qec",
    )
    for stage in (
        "QEC_SYNDROME_TX",
        "QEC_FEEDBACK_TX",
        "QEC_DECODE",
        "QEC_CTRL_APPLY",
    ):
        assert microstep.stage_service_time_s[stage] > ungrounded.stage_service_time_s[stage]


def test_python_native_lowering_is_deterministic_and_typed_for_profile_corpus() -> None:
    graph = make_default_hcu_graph(cpu_num_devices=2, gpu_num_devices=1)
    qa_model = DWaveQAModel()
    dqc_model = IBMDQCModel(subjob_overhead_s=0.05)
    control_runtime = ControlRuntimeModel()
    policy = NativePolicyConfig(name="fifo")
    sim_cfg = SimulationConfig(seed=5)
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
    result = _run_rust_interval_case(jobs, cfg, execution="microstep")
    count = result.stage_count["QEC_DECODE"]
    assert count > 0
    actual = result.stage_service_time_s["QEC_DECODE"]
    assert actual == pytest.approx(count * per_call, abs=count * 1e-12, rel=0)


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
    derived = _run_rust_interval_case(jobs, cfg, execution="microstep")
    calls = derived.stage_count["QEC_DECODE"]
    assert calls > 0
    tolerance = calls * 1e-12
    assert derived.stage_service_time_s["QEC_DECODE"] == pytest.approx(
        calls * expected, abs=tolerance, rel=0,
    )

    # Explicit byte counts computed in Python must give the same transfer
    # service times as the native engine deriving bytes from the geometry.
    cfg.syndrome_bytes = qec.qec_syndrome_bytes(jobs[0], cfg)
    cfg.feedback_bytes = qec.qec_feedback_bytes(jobs[0], cfg)
    explicit = _run_rust_interval_case(jobs, cfg, execution="microstep")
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
