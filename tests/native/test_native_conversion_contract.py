from __future__ import annotations

import copy
import json
import math
import random
import struct
from dataclasses import replace

import pytest

from hybridqc.hcu.replicas import graph_with_replicas
from hybridqc.hcu.runtime_profiles import (
    ControlRuntimeModel,
    DQCSubroutineModel,
    DWaveQAModel,
    IBMDQCModel,
)
from hybridqc.hcu.topology import make_default_hcu_graph
from hybridqc.modeling.simulation import SimulationConfig
from hybridqc.native import (
    NativePolicyConfig,
    build_native_config,
    native_available,
    normalize_jobs_native,
)
from hybridqc.native import convert as native_convert
from hybridqc.native import interface as native_interface
from hybridqc.native.config import (
    normalize_arrival_config,
    normalize_compilation_config,
    normalize_cutting_config,
    normalize_qec_config,
    normalize_qem_config,
)
from hybridqc.native.config import (
    normalize_planning_config as normalize_native_planning_config,
)
from hybridqc.native.job_lowering import normalize_jobs
from hybridqc.planning.dqc import (
    DQCPlanCaps,
    order_dqc_batches,
    plan_dqc_batches_ffd,
)
from hybridqc.subroutines.circuit_cutting import CircuitCuttingConfig
from hybridqc.subroutines.compilation import CompilationConfig
from hybridqc.subroutines.qec import QECConfig
from hybridqc.subroutines.qem import QEMConfig
from hybridqc.subroutines.quality import BacklogAwareLoadSheddingModel
from hybridqc.workloads.arrivals import generate_poisson_arrivals
from hybridqc.workloads.profiles import DQC_ONLY_PIPELINE, FULL_PIPELINE
from hybridqc.workloads.spec import DQCPubSpec, JobSpec


def _quality_job(job_id: int = 70, *, qa_shots: int = 1, p1: float | None = 0.5) -> JobSpec:
    meta = {} if p1 is None else {"qa_success_p": p1}
    return JobSpec(
        job_id=job_id,
        pipeline=FULL_PIPELINE,
        meta=meta,
        qa_shots=qa_shots,
        qa_logical_qubits=128,
        dqc_logical_qubits=32,
        dqc_shots=500,
        dqc_num_circuits=64,
    )


def _normalize_quality_job(
    job: JobSpec,
    quality: object | None = None,
    *,
    compilation: CompilationConfig | None = None,
):
    return normalize_jobs(
        [job],
        graph=make_default_hcu_graph(cpu_num_devices=1, gpu_num_devices=1),
        qa_model=DWaveQAModel(),
        dqc_model=IBMDQCModel(),
        quality_cfg=quality
        or BacklogAwareLoadSheddingModel(
            target_confidence=0.75,
            size_penalty_alpha=0.0,
        ),
        compilation_cfg=compilation,
        sim_seed=11,
    )[0]


def test_native_scheduler_config_defaults_to_microstep() -> None:
    scheduler = native_interface.NativeSchedulerConfig()

    assert scheduler.execution == "microstep"
    assert scheduler.parallel_domains is False


def test_native_scheduler_config_serializes_microstep_selection() -> None:
    scheduler = native_interface.NativeSchedulerConfig(
        execution="microstep",
        parallel_domains=True,
    )

    assert scheduler.to_dict() == {
        "execution": "microstep",
        "parallel_domains": True,
    }


def _planning_jobs() -> list[JobSpec]:
    return [
        JobSpec(
            job_id=3,
            pipeline=DQC_ONLY_PIPELINE,
            dqc_num_circuits=3,
            dqc_shots=2,
            dqc_circuit_len_us=30.0,
        ),
        JobSpec(
            job_id=1,
            pipeline=DQC_ONLY_PIPELINE,
            dqc_num_circuits=1,
            dqc_shots=2,
            dqc_circuit_len_us=10.0,
        ),
        JobSpec(
            job_id=2,
            pipeline=DQC_ONLY_PIPELINE,
            dqc_num_circuits=2,
            dqc_shots=2,
            dqc_circuit_len_us=20.0,
        ),
    ]


def _f64_bits(value: float) -> str:
    return struct.pack(">d", float(value)).hex()


def test_planning_manifest_matches_canonical_planner_and_batch_order() -> None:
    jobs = _planning_jobs()
    dqc = IBMDQCModel(
        subjob_overhead_s=0.05,
        rep_delay_us=250.0,
        subroutines=DQCSubroutineModel(
            fixed_circuit_overhead_us=7.0,
            measure_us=2.0,
            per_shot_measure=3.0,
        ),
    )
    cfg = native_interface.NativePlanningConfig(
        enabled=True,
        rule="lpt",
        max_tasks=2,
        max_total_exec=8,
        max_batch_pred_time_s=1.0,
    )

    prepared = native_convert.normalize_planning_config(
        cfg,
        jobs=jobs,
        dqc_model=dqc,
    )
    manifest = prepared.manifest

    assert manifest is not None
    canonical_jobs = sorted(jobs, key=lambda job: job.job_id)
    caps = DQCPlanCaps(
        max_tasks=cfg.max_tasks,
        max_total_exec=cfg.max_total_exec,
        max_batch_pred_time_s=cfg.max_batch_pred_time_s,
    )
    batches = plan_dqc_batches_ffd(canonical_jobs, dqc, caps)
    ordered = order_dqc_batches(
        {job.job_id: job for job in canonical_jobs}, dqc, batches, rule=cfg.rule
    )
    batch_indices = {tuple(batch): index for index, batch in enumerate(batches)}

    assert manifest.source_job_ids == (1, 2, 3)
    assert manifest.batches == tuple(tuple(batch) for batch in batches)
    assert manifest.batch_order == tuple(batch_indices[tuple(batch)] for batch in ordered)
    assert manifest.rule == "lpt"
    assert manifest.max_tasks == 2
    assert manifest.max_total_exec == 8
    assert manifest.max_batch_pred_time_s_f64_bits == _f64_bits(1.0)
    assert manifest.subjob_overhead_s_f64_bits == _f64_bits(0.05)
    assert manifest.rep_delay_us_f64_bits == _f64_bits(250.0)
    assert tuple(fact.job_id for fact in manifest.job_facts) == manifest.source_job_ids
    jobs_by_id = {job.job_id: job for job in jobs}
    for fact in manifest.job_facts:
        job = jobs_by_id[fact.job_id]
        execution_count = job.dqc_num_circuits * job.dqc_shots
        predicted_work_s = execution_count * (
            (250.0 + job.dqc_circuit_len_us + 6.0) * 1e-6
        ) + job.dqc_num_circuits * (7.0 * 1e-6)
        assert fact.num_circuits == job.dqc_num_circuits
        assert fact.shots == job.dqc_shots
        assert fact.execution_count == execution_count
        assert fact.circuit_len_us_f64_bits == _f64_bits(job.dqc_circuit_len_us)
        assert fact.per_circuit_overhead_us_f64_bits == _f64_bits(7.0)
        assert fact.per_shot_overhead_us_f64_bits == _f64_bits(6.0)
        assert fact.predicted_work_s_f64_bits == _f64_bits(predicted_work_s)
    assert prepared.to_dict()["manifest"] == manifest.to_dict()
    assert native_interface.NativePlanningManifest.from_dict(manifest.to_dict()) == manifest


def test_planning_is_canonical_under_input_reversal_and_exact_ties() -> None:
    jobs = [
        JobSpec(
            job_id=job_id,
            pipeline=DQC_ONLY_PIPELINE,
            dqc_num_circuits=1,
            dqc_shots=1,
            dqc_circuit_len_us=1.0,
        )
        for job_id in (9, 2, 5)
    ]
    dqc = IBMDQCModel(subjob_overhead_s=0.0, rep_delay_us=0.0)
    cfg = native_interface.NativePlanningConfig(
        enabled=True,
        rule="fifo",
        max_tasks=3,
        max_total_exec=3,
        max_batch_pred_time_s=1.0,
    )

    forward_batches = plan_dqc_batches_ffd(jobs, dqc, DQCPlanCaps(3, 3, 1.0))
    reverse_batches = plan_dqc_batches_ffd(list(reversed(jobs)), dqc, DQCPlanCaps(3, 3, 1.0))
    forward = native_convert.normalize_planning_config(cfg, jobs=jobs, dqc_model=dqc).manifest
    reverse = native_convert.normalize_planning_config(
        cfg, jobs=list(reversed(jobs)), dqc_model=dqc
    ).manifest

    assert forward_batches == reverse_batches == [[2, 5, 9]]
    assert forward == reverse


def test_planning_manifest_preserves_exact_cap_boundaries() -> None:
    jobs = [
        JobSpec(
            job_id=job_id,
            pipeline=DQC_ONLY_PIPELINE,
            dqc_num_circuits=1,
            dqc_shots=1,
            dqc_circuit_len_us=250_000.0,
        )
        for job_id in (1, 2, 3)
    ]
    dqc = IBMDQCModel(subjob_overhead_s=0.0, rep_delay_us=0.0)
    one_job_s = dqc.exec_time_s(1, 1, circuit_len_us=250_000.0)
    cfg = native_interface.NativePlanningConfig(
        enabled=True,
        rule="spt",
        max_tasks=2,
        max_total_exec=2,
        max_batch_pred_time_s=2.0 * one_job_s,
    )

    manifest = native_convert.normalize_planning_config(cfg, jobs=jobs, dqc_model=dqc).manifest

    assert manifest is not None
    assert manifest.batches == ((1, 2), (3,))
    assert manifest.max_batch_pred_time_s_f64_bits == _f64_bits(2.0 * one_job_s)


def test_planning_manifest_canonicalizes_zero_bits_and_rejects_signed_zero_wire() -> None:
    jobs = [
        JobSpec(
            job_id=1,
            pipeline=DQC_ONLY_PIPELINE,
            dqc_num_circuits=1,
            dqc_shots=1,
            dqc_circuit_len_us=-0.0,
        )
    ]
    dqc = IBMDQCModel(subjob_overhead_s=-0.0, rep_delay_us=-0.0)
    prepared = native_convert.normalize_planning_config(
        native_interface.NativePlanningConfig(enabled=True), jobs=jobs, dqc_model=dqc
    )
    manifest = prepared.manifest

    assert manifest is not None
    fact = manifest.job_facts[0]
    zero_bits = "0000000000000000"
    assert fact.circuit_len_us_f64_bits == zero_bits
    assert fact.per_circuit_overhead_us_f64_bits == zero_bits
    assert fact.per_shot_overhead_us_f64_bits == zero_bits
    assert fact.predicted_work_s_f64_bits == zero_bits
    assert manifest.subjob_overhead_s_f64_bits == zero_bits
    assert manifest.rep_delay_us_f64_bits == zero_bits

    for field in (
        "circuit_len_us_f64_bits",
        "per_circuit_overhead_us_f64_bits",
        "per_shot_overhead_us_f64_bits",
        "predicted_work_s_f64_bits",
    ):
        with pytest.raises(ValueError, match="canonical positive zero"):
            replace(fact, **{field: "8000000000000000"})
    for field in ("subjob_overhead_s_f64_bits", "rep_delay_us_f64_bits"):
        with pytest.raises(ValueError, match="canonical positive zero"):
            replace(manifest, **{field: "8000000000000000"})


def test_custom_planning_strategy_is_injected_without_monkeypatching() -> None:
    from hybridqc.native.lowering.planning import build_planning_manifest
    from hybridqc.planning.dqc import DQCPlanningStrategy

    jobs = _planning_jobs()
    dqc = IBMDQCModel(subjob_overhead_s=0.05, rep_delay_us=250.0)
    calls: list[str] = []

    def plan_batches(source_jobs, model, caps):
        calls.append("plan")
        assert [job.job_id for job in source_jobs] == [1, 2, 3]
        assert model is dqc
        assert caps.max_tasks == 2
        return [[1, 3], [2]]

    def order_batches(jobs_by_id, model, batches, rule):
        calls.append("order")
        assert set(jobs_by_id) == {1, 2, 3}
        assert model is dqc
        assert rule == "lpt"
        return list(reversed(batches))

    strategy = DQCPlanningStrategy(
        plan_batches=plan_batches,
        order_batches=order_batches,
    )
    manifest = build_planning_manifest(
        jobs,
        dqc,
        native_interface.NativePlanningConfig(
            enabled=True,
            rule="lpt",
            max_tasks=2,
        ),
        strategy=strategy,
    )

    assert calls == ["plan", "order"]
    assert manifest is not None
    assert manifest.batches == ((1, 3), (2,))
    assert manifest.batch_order == (1, 0)


def test_prepared_planning_manifest_validates_without_rerunning_strategy() -> None:
    from hybridqc.planning.dqc import DQCPlanningStrategy

    jobs = _planning_jobs()
    dqc = IBMDQCModel(subjob_overhead_s=0.05, rep_delay_us=250.0)
    calls = {"plan": 0, "order": 0}

    def count_plan(source_jobs, model, caps):
        calls["plan"] += 1
        return plan_dqc_batches_ffd(source_jobs, model, caps)

    def count_order(jobs_by_id, model, batches, rule):
        calls["order"] += 1
        return order_dqc_batches(jobs_by_id, model, batches, rule=rule)

    strategy = DQCPlanningStrategy(
        plan_batches=count_plan,
        order_batches=count_order,
    )
    prepared = normalize_native_planning_config(
        native_interface.NativePlanningConfig(enabled=True, rule="lpt"),
        jobs=jobs,
        dqc_model=dqc,
        strategy=strategy,
    )
    assert calls == {"plan": 1, "order": 1}

    calls.update(plan=0, order=0)
    build_native_config(
        graph=make_default_hcu_graph(cpu_num_devices=1, gpu_num_devices=1),
        sim_cfg=SimulationConfig(seed=3),
        policy=NativePolicyConfig(name="fifo"),
        dqc_model=dqc,
        planning_cfg=prepared,
    )
    normalize_jobs(
        jobs,
        graph=make_default_hcu_graph(cpu_num_devices=1, gpu_num_devices=1),
        qa_model=DWaveQAModel(),
        dqc_model=dqc,
        planning_cfg=prepared,
    )

    assert calls == {"plan": 0, "order": 0}


def test_planning_config_serializes_model_authority_and_rejects_conflicts() -> None:
    jobs = _planning_jobs()
    dqc = IBMDQCModel(subjob_overhead_s=0.05, rep_delay_us=250.0)
    prepared = native_convert.normalize_planning_config(
        native_interface.NativePlanningConfig(enabled=True), jobs=jobs, dqc_model=dqc
    )

    with pytest.raises(ValueError, match="metadata dqc_model"):
        build_native_config(
            graph=make_default_hcu_graph(cpu_num_devices=1, gpu_num_devices=1),
            sim_cfg=SimulationConfig(seed=3),
            policy=NativePolicyConfig(name="fifo"),
            dqc_model=dqc,
            planning_cfg=prepared,
            metadata={"dqc_model": {"rep_delay_us": 1.0}},
        )
    with pytest.raises(ValueError, match=r"planning manifest.*dqc_model"):
        build_native_config(
            graph=make_default_hcu_graph(cpu_num_devices=1, gpu_num_devices=1),
            sim_cfg=SimulationConfig(seed=3),
            policy=NativePolicyConfig(name="fifo"),
            dqc_model=IBMDQCModel(subjob_overhead_s=0.1, rep_delay_us=250.0),
            planning_cfg=prepared,
        )

    config = build_native_config(
        graph=make_default_hcu_graph(cpu_num_devices=1, gpu_num_devices=1),
        sim_cfg=SimulationConfig(seed=3),
        policy=NativePolicyConfig(name="fifo"),
        dqc_model=dqc,
        planning_cfg=prepared,
    )
    manifest = config.runtime.planning.manifest

    assert config.metadata["dqc_model"]["subjob_overhead_s"] == 0.05
    assert config.metadata["dqc_model"]["rep_delay_us"] == 250.0
    assert manifest is not None
    assert manifest.subjob_overhead_s_f64_bits == _f64_bits(dqc.subjob_overhead_s)
    assert manifest.rep_delay_us_f64_bits == _f64_bits(dqc.rep_delay_us)


def test_dqc_planning_caps_are_mutable() -> None:
    caps = DQCPlanCaps()

    caps.max_tasks = 1

    assert caps.max_tasks == 1


def test_planning_manifest_rejects_duplicate_jobs_and_predicted_work_forgery() -> None:
    jobs = _planning_jobs()
    dqc = IBMDQCModel(subjob_overhead_s=0.05)
    cfg = native_interface.NativePlanningConfig(enabled=True)

    with pytest.raises(ValueError, match="duplicate planning job id"):
        native_convert.normalize_planning_config(
            cfg,
            jobs=[jobs[0], copy.deepcopy(jobs[0])],
            dqc_model=dqc,
        )

    prepared = native_convert.normalize_planning_config(cfg, jobs=jobs, dqc_model=dqc)
    assert prepared.manifest is not None
    first = prepared.manifest.job_facts[0]
    forged_fact = replace(first, predicted_work_s_f64_bits=_f64_bits(99.0))
    forged_manifest = replace(
        prepared.manifest,
        job_facts=(forged_fact, *prepared.manifest.job_facts[1:]),
    )
    forged_cfg = replace(prepared, manifest=forged_manifest)

    with pytest.raises(ValueError, match="planning manifest disagrees"):
        native_convert.normalize_planning_config(
            forged_cfg,
            jobs=jobs,
            dqc_model=dqc,
        )


def test_planning_conversion_is_disabled_noop_and_enabled_does_not_reorder() -> None:
    jobs = _planning_jobs()
    dqc = IBMDQCModel()
    disabled = native_interface.NativePlanningConfig(enabled=False)
    enabled = native_interface.NativePlanningConfig(enabled=True, rule="lpt")

    disabled_prepared = native_convert.normalize_planning_config(disabled, jobs=jobs, dqc_model=dqc)

    assert disabled_prepared.manifest is None
    assert "manifest" not in disabled_prepared.to_dict()
    assert [job.job_id for job in jobs] == [3, 1, 2]

    graph = make_default_hcu_graph(cpu_num_devices=1, gpu_num_devices=1)
    absent_jobs = normalize_jobs(
        jobs,
        graph=graph,
        qa_model=DWaveQAModel(),
        dqc_model=dqc,
    )
    disabled_jobs = normalize_jobs(
        jobs,
        graph=graph,
        qa_model=DWaveQAModel(),
        dqc_model=dqc,
        planning_cfg=disabled,
    )
    enabled_jobs = normalize_jobs(
        jobs,
        graph=graph,
        qa_model=DWaveQAModel(),
        dqc_model=dqc,
        planning_cfg=enabled,
    )
    assert [job.to_dict() for job in disabled_jobs] == [job.to_dict() for job in absent_jobs]
    assert [job.job_id for job in enabled_jobs] == [3, 1, 2]


def test_native_planning_facade_preserves_source_order() -> None:
    from hybridqc.native.planning import apply_planning

    jobs = _planning_jobs()

    planned = apply_planning(
        jobs,
        IBMDQCModel(),
        native_interface.NativePlanningConfig(enabled=True, rule="lpt"),
    )

    assert planned is jobs
    assert [job.job_id for job in planned] == [3, 1, 2]


def test_normalized_planning_jobs_keep_input_order_and_anchor_manifest_facts() -> None:
    jobs = _planning_jobs()
    jobs.append(JobSpec(job_id=4, pipeline=("PRE", "POST")))
    dqc = IBMDQCModel(subjob_overhead_s=0.05)
    planning = native_convert.normalize_planning_config(
        native_interface.NativePlanningConfig(enabled=True, rule="spt"),
        jobs=jobs,
        dqc_model=dqc,
    )

    normalized = normalize_jobs(
        jobs,
        graph=make_default_hcu_graph(cpu_num_devices=1, gpu_num_devices=1),
        qa_model=DWaveQAModel(),
        dqc_model=dqc,
        planning_cfg=planning,
    )
    manifest = planning.manifest

    assert manifest is not None
    assert [job.job_id for job in normalized] == [3, 1, 2, 4]
    facts_by_id = {fact.job_id: fact for fact in manifest.job_facts}
    for job in normalized[:3]:
        fact = facts_by_id[job.job_id]
        assert job.meta["planning_num_circuits"] == fact.num_circuits
        assert job.meta["planning_shots"] == fact.shots
        assert job.meta["planning_circuit_len_us_f64_bits"] == fact.circuit_len_us_f64_bits
        assert (
            job.meta["planning_per_circuit_overhead_us_f64_bits"]
            == fact.per_circuit_overhead_us_f64_bits
        )
        assert (
            job.meta["planning_per_shot_overhead_us_f64_bits"] == fact.per_shot_overhead_us_f64_bits
        )
    assert "planning_num_circuits" not in normalized[3].meta


def test_public_planning_api_shares_one_prepared_manifest_across_config_and_jobs() -> None:
    jobs = _planning_jobs()
    dqc = IBMDQCModel(subjob_overhead_s=0.05, rep_delay_us=250.0)
    prepared = normalize_native_planning_config(
        native_interface.NativePlanningConfig(enabled=True, rule="lpt"),
        jobs=jobs,
        dqc_model=dqc,
    )

    config = build_native_config(
        graph=make_default_hcu_graph(cpu_num_devices=1, gpu_num_devices=1),
        sim_cfg=SimulationConfig(seed=3),
        policy=NativePolicyConfig(name="fifo"),
        dqc_model=dqc,
        planning_cfg=prepared,
    )
    normalized = normalize_jobs(
        jobs,
        graph=make_default_hcu_graph(cpu_num_devices=1, gpu_num_devices=1),
        qa_model=DWaveQAModel(),
        dqc_model=dqc,
        planning_cfg=prepared,
    )

    assert prepared.manifest is not None
    assert config.runtime.planning is prepared
    assert config.runtime.planning.manifest is prepared.manifest
    facts_by_job = {fact.job_id: fact for fact in prepared.manifest.job_facts}
    assert [job.job_id for job in normalized] == [3, 1, 2]
    assert all(
        job.meta["planning_circuit_len_us_f64_bits"]
        == facts_by_job[job.job_id].circuit_len_us_f64_bits
        for job in normalized
    )


def test_build_native_config_rejects_unsigned_enabled_planning() -> None:
    with pytest.raises(ValueError, match="prepared planning manifest"):
        build_native_config(
            graph=make_default_hcu_graph(cpu_num_devices=1, gpu_num_devices=1),
            sim_cfg=SimulationConfig(seed=3),
            policy=NativePolicyConfig(name="fifo"),
            dqc_model=IBMDQCModel(),
            planning_cfg=native_interface.NativePlanningConfig(enabled=True),
        )


def test_build_native_config_requires_planning_model_authority() -> None:
    jobs = _planning_jobs()
    prepared = normalize_native_planning_config(
        native_interface.NativePlanningConfig(enabled=True),
        jobs=jobs,
        dqc_model=IBMDQCModel(subjob_overhead_s=0.05),
    )

    with pytest.raises(ValueError, match="dqc_model"):
        build_native_config(
            graph=make_default_hcu_graph(cpu_num_devices=1, gpu_num_devices=1),
            sim_cfg=SimulationConfig(seed=3),
            policy=NativePolicyConfig(name="fifo"),
            planning_cfg=prepared,
        )


def test_build_native_config_carries_default_scheduler_selection() -> None:
    config = build_native_config(
        graph=make_default_hcu_graph(cpu_num_devices=1, gpu_num_devices=1),
        sim_cfg=SimulationConfig(seed=3),
        policy=NativePolicyConfig(name="fifo"),
    )

    assert config.runtime.scheduler == native_interface.NativeSchedulerConfig()
    assert config.to_dict()["runtime"]["scheduler"] == {
        "execution": "microstep",
        "parallel_domains": False,
    }


def test_build_native_config_carries_explicit_scheduler_selection() -> None:
    scheduler = native_interface.NativeSchedulerConfig(
        execution="microstep",
        parallel_domains=True,
    )
    config = build_native_config(
        graph=make_default_hcu_graph(cpu_num_devices=1, gpu_num_devices=1),
        sim_cfg=SimulationConfig(seed=3),
        policy=NativePolicyConfig(name="fifo"),
        scheduler_cfg=scheduler,
    )

    assert config.runtime.scheduler == scheduler


def test_native_arrival_config_defaults_include_bounded_slice() -> None:
    arrival = native_interface.NativeArrivalConfig()

    assert arrival.seed_authority is None
    assert arrival.stream == 0
    assert arrival.job_count_bound == 0
    assert arrival.to_dict()["seed_authority"] is None
    assert arrival.to_dict()["stream"] == 0
    assert arrival.to_dict()["job_count_bound"] == 0


def test_normalize_arrival_config_uses_sim_horizon_for_arbitrary_config() -> None:
    arrival_cfg = type("ArrivalConfig", (), {"mode": "poisson"})()
    sim_cfg = type("SimConfig", (), {"horizon_s": 42.0})()

    arrival = normalize_arrival_config(arrival_cfg, sim_cfg)

    assert arrival.horizon_s == 42.0
    assert arrival.seed_authority is None
    assert arrival.stream == 0
    assert arrival.job_count_bound == 0


def test_normalize_arrival_config_round_trips_explicit_bounded_slice() -> None:
    arrival_cfg = type(
        "ArrivalConfig",
        (),
        {
            "mode": "mmpp2",
            "horizon_s": 24.0,
            "seed_authority": 17,
            "stream": 3,
            "job_count_bound": 120,
        },
    )()

    arrival = normalize_arrival_config(arrival_cfg, type("SimConfig", (), {"horizon_s": 8.0})())

    assert arrival.to_dict() == {
        "mode": "mmpp2",
        "horizon_s": 24.0,
        "rate_per_s": 0.0,
        "mmpp_lambda0": 0.02,
        "mmpp_lambda1": 0.20,
        "mmpp_q01": 0.02,
        "mmpp_q10": 0.05,
        "seed_authority": 17,
        "stream": 3,
        "job_count_bound": 120,
        "legacy_replay": (),
    }


def test_native_job_conversion_preserves_arrivals_for_rust_process_authority(monkeypatch) -> None:
    def reject_python_generation(*_args, **_kwargs):
        raise AssertionError("Python must not pre-resolve native arrival processes")

    monkeypatch.setattr(
        native_convert,
        "generate_poisson_arrivals",
        reject_python_generation,
        raising=False,
    )
    arrival_cfg = type(
        "ArrivalConfig",
        (),
        {
            "mode": "poisson",
            "horizon_s": 10.0,
            "rate_per_s": float("inf"),
            "seed_authority": 42,
            "stream": 17,
            "job_count_bound": 2,
        },
    )()
    jobs = [
        JobSpec(job_id=2, arrive_time_s=8.0, pipeline=DQC_ONLY_PIPELINE),
        JobSpec(job_id=1, arrive_time_s=3.0, pipeline=DQC_ONLY_PIPELINE),
    ]

    native_jobs = normalize_jobs(
        jobs,
        graph=make_default_hcu_graph(cpu_num_devices=1, gpu_num_devices=1),
        qa_model=DWaveQAModel(),
        dqc_model=IBMDQCModel(),
        arrival_cfg=arrival_cfg,
    )

    assert [job.arrive_time_s for job in native_jobs] == [8.0, 3.0]


def test_legacy_arrival_replay_matches_python_helper_without_mutating_jobs() -> None:
    jobs = [
        JobSpec(job_id=2, arrive_time_s=8.0, pipeline=DQC_ONLY_PIPELINE),
        JobSpec(job_id=1, arrive_time_s=3.0, pipeline=DQC_ONLY_PIPELINE),
    ]
    original = [(job.job_id, job.arrive_time_s) for job in jobs]
    helper_times = generate_poisson_arrivals(random.Random(7), 20.0, 1.0)

    replay = native_convert.build_legacy_arrival_replay_config(
        jobs,
        arrival_times_s=helper_times,
        horizon_s=20.0,
    )

    assert [(job.job_id, job.arrive_time_s) for job in jobs] == original
    assert replay.mode == "legacy_replay_v1"
    assert replay.job_count_bound == 2
    expected_ticks = [round(value * 1_000_000_000_000) for value in sorted(helper_times)[:2]]
    assert [(entry.job_id, int(entry.arrival_tick)) for entry in replay.legacy_replay] == [
        (1, expected_ticks[0]),
        (2, expected_ticks[1]),
    ]


def test_legacy_arrival_replay_requires_exact_unique_jobs_and_enough_times() -> None:
    duplicate_jobs = [
        JobSpec(job_id=1, pipeline=DQC_ONLY_PIPELINE),
        JobSpec(job_id=1, pipeline=DQC_ONLY_PIPELINE),
    ]
    with pytest.raises(ValueError, match="duplicate job id"):
        native_convert.build_legacy_arrival_replay_config(
            duplicate_jobs,
            arrival_times_s=[0.1, 0.2],
            horizon_s=1.0,
        )

    with pytest.raises(ValueError, match="needs at least 2 arrival times"):
        native_convert.build_legacy_arrival_replay_config(
            [
                JobSpec(job_id=1, pipeline=DQC_ONLY_PIPELINE),
                JobSpec(job_id=2, pipeline=DQC_ONLY_PIPELINE),
            ],
            arrival_times_s=[0.1],
            horizon_s=1.0,
        )


def test_legacy_arrival_replay_quantizes_once_and_enforces_the_tick_horizon() -> None:
    jobs = [
        JobSpec(job_id=1, pipeline=DQC_ONLY_PIPELINE),
        JobSpec(job_id=2, pipeline=DQC_ONLY_PIPELINE),
    ]
    replay = native_convert.build_legacy_arrival_replay_config(
        jobs,
        arrival_times_s=[0.4e-12, 0.5e-12],
        horizon_s=2.0e-12,
    )
    assert [entry.arrival_tick for entry in replay.legacy_replay] == ["0", "1"]

    with pytest.raises(ValueError, match="strict horizon"):
        native_convert.build_legacy_arrival_replay_config(
            [JobSpec(job_id=1, pipeline=DQC_ONLY_PIPELINE)],
            arrival_times_s=[0.6e-12],
            horizon_s=1.4e-12,
        )


def test_native_circuit_cutting_conversion_preserves_signed_oracle_facts() -> None:
    if not native_available():
        return
    graph = make_default_hcu_graph(cpu_num_devices=1, gpu_num_devices=1)
    cutting = CircuitCuttingConfig(
        enabled=True,
        variant="wire_cutting_qpd",
        optimizer_device="CPU",
        reconstruction_device="GPU",
        execution_model="exact_qpd",
        scheduling_mode="multiplier_only",
    )
    cfg = build_native_config(
        graph=graph,
        sim_cfg=SimulationConfig(seed=3),
        policy=NativePolicyConfig(name="fifo"),
        qa_model=DWaveQAModel(),
        dqc_model=IBMDQCModel(subjob_overhead_s=0.05),
        control_runtime=ControlRuntimeModel(),
        cutting_cfg=cutting,
    )

    native_job = normalize_jobs_native(
        cfg,
        [
            JobSpec(
                job_id=25,
                pipeline=DQC_ONLY_PIPELINE,
                dqc_depth=1200,
                dqc_num_circuits=2,
                dqc_shots=100,
                dqc_logical_qubits=32,
            )
        ],
    )[0]

    assert native_job.meta["cutting_variant"] == "wire_cutting_qpd"
    assert native_job.meta["cutting_scheduling_mode"] == "multiplier_only"
    assert native_job.meta["cutting_execution_model"] == "exact_qpd"
    assert native_job.meta["cutting_cuts"] == 1
    assert native_job.meta["cutting_fragment_count"] == 2
    assert native_job.meta["cutting_qpd_gamma"] == 4.0
    assert native_job.meta["cutting_gamma_squared"] == 16.0
    assert native_job.meta["cutting_sampling_overhead"] == 16.0
    assert native_job.meta["cutting_exec_multiplier_exact"] == 16.0
    assert native_job.meta["cutting_exec_multiplier_sampled"] == 10.0
    assert native_job.meta["cutting_exec_multiplier"] == 16.0
    assert native_job.meta["cutting_fragment_qubits"] == 16
    assert native_job.meta["cutting_fragment_depth"] == 600
    assert native_job.meta["cutting_scheduler_fragments"] == 16
    assert [task.stage for task in native_job.tasks] == [
        "PRE",
        "TRANSFORM",
        "CUT_SELECT",
        "CUT_METADATA_TX",
        "CUT_PREPARE",
        "SEND_DQC",
        "DQC_CTRL_STAGE",
        "DQC",
        "DQC_CTRL_READOUT",
        "RECV_DQC",
        "CUT_RESULT_TX",
        "CUT_RECONSTRUCT",
        "POST",
    ]


def test_native_conversion_keeps_full_stage_qec_compact_for_native_runtime() -> None:
    graph = make_default_hcu_graph(cpu_num_devices=1, gpu_num_devices=1)
    qec = QECConfig(
        enabled=True,
        model="full_stage",
        decoder="mwpm",
        code_family="surface_rotated",
        code_distance=7,
        rounds=25,
    )
    native_jobs = normalize_jobs(
        [
            JobSpec(
                job_id=5,
                pipeline=DQC_ONLY_PIPELINE,
                dqc_depth=1400,
                dqc_num_circuits=12,
                dqc_shots=256,
                dqc_logical_qubits=36,
            )
        ],
        graph=graph,
        qa_model=DWaveQAModel(),
        dqc_model=IBMDQCModel(subjob_overhead_s=0.05),
        control_runtime=ControlRuntimeModel(),
        qec_cfg=qec,
        policy=NativePolicyConfig(name="fifo"),
        sim_seed=3,
    )

    native_tasks = native_jobs[0].tasks
    stages = [task.stage for task in native_tasks]
    assert stages == list(DQC_ONLY_PIPELINE)
    assert "QEC_READOUT" not in stages
    assert "QEC_DECODE" not in stages
    assert sum(task.stage == "DQC" for task in native_tasks) == 1


def test_native_conversion_emits_dqc_pub_interval_contract() -> None:
    graph = make_default_hcu_graph(cpu_num_devices=1, gpu_num_devices=1)
    pubs = (
        DQCPubSpec(
            pub_id="pub-a",
            protected_lifetime_us=12.0,
            shots=2,
            setup_s=3.0e-6,
            readout_reset_s=5.0e-6,
            inter_pub_gap_s=7.0e-6,
        ),
        DQCPubSpec(
            pub_id="pub-b",
            protected_lifetime_us=20.0,
            shots=1,
            setup_s=11.0e-6,
            readout_reset_s=0.0,
        ),
    )
    native_jobs = normalize_jobs(
        [JobSpec(job_id=6, pipeline=DQC_ONLY_PIPELINE, dqc_pubs=pubs)],
        graph=graph,
        qa_model=DWaveQAModel(),
        dqc_model=IBMDQCModel(subjob_overhead_s=0.05),
        control_runtime=ControlRuntimeModel(),
        policy=NativePolicyConfig(name="fifo"),
        sim_seed=3,
    )

    meta = native_jobs[0].meta
    assert meta["dqc_pub_count"] == 2
    assert meta["dqc_total_shots"] == 3
    assert meta["dqc_pub_shots_homogeneous"] is False
    assert math.isclose(meta["qec_protected_lifetime_total_s"], 44.0e-6)
    assert math.isclose(meta["dqc_qec_protected_total_s"], 44.0e-6)
    assert math.isclose(meta["dqc_active_exec_total_s"], 44.0e-6)
    assert math.isclose(meta["dqc_resource_occupied_total_s"], 75.0e-6)
    assert meta["dqc_pubs"][0]["pub_id"] == "pub-a"
    by_stage = {task.stage: task for task in native_jobs[0].tasks}
    assert by_stage["DQC_CTRL_STAGE"].meta["dqc_batch_exec_units"] == 3
    assert math.isclose(by_stage["DQC_CTRL_STAGE"].meta["dqc_batch_pred_s"], 75.0e-6)
    assert math.isclose(by_stage["DQC"].duration_s, 75.0e-6)
    assert meta["dqc_resource_occupied_intervals"] == [
        {
            "pub_index": 0,
            "pub_id": "pub-a",
            "start_s": 0.0,
            "end_s": 44.0e-6,
            "duration_s": 44.0e-6,
            "shots": 2,
        },
        {
            "pub_index": 1,
            "pub_id": "pub-b",
            "start_s": 44.0e-6,
            "end_s": 75.0e-6,
            "duration_s": 31.0e-6,
            "shots": 1,
        },
    ]
    assert meta["qec_protected_lifetime_intervals"] == [
        {
            "pub_index": 0,
            "pub_id": "pub-a",
            "start_s": 3.0e-6,
            "protected_s": 12.0e-6,
            "period_s": 17.0e-6,
            "repeat_count": 2,
            "total_protected_s": 24.0e-6,
            "end_s": 32.0e-6,
            "qec_enabled": True,
        },
        {
            "pub_index": 1,
            "pub_id": "pub-b",
            "start_s": 55.0e-6,
            "protected_s": 20.0e-6,
            "period_s": 20.0e-6,
            "repeat_count": 1,
            "total_protected_s": 20.0e-6,
            "end_s": 75.0e-6,
            "qec_enabled": True,
        },
    ]


def test_native_raw_normalization_emits_dqc_pub_interval_contract() -> None:
    if not native_available():
        return
    graph = make_default_hcu_graph(cpu_num_devices=1, gpu_num_devices=1)
    qec = QECConfig(enabled=True, model="full_stage", interval_scope="stage")
    cfg = build_native_config(
        graph=graph,
        sim_cfg=SimulationConfig(seed=3),
        policy=NativePolicyConfig(name="fifo"),
        qa_model=DWaveQAModel(),
        dqc_model=IBMDQCModel(subjob_overhead_s=0.05),
        control_runtime=ControlRuntimeModel(),
        qec_cfg=qec,
    )
    pubs = (
        DQCPubSpec(
            pub_id="raw-a",
            protected_lifetime_us=10.0,
            shots=3,
            setup_s=2.0e-6,
            readout_reset_s=1.0e-6,
            inter_pub_gap_s=4.0e-6,
        ),
        DQCPubSpec(
            pub_id="raw-b",
            protected_lifetime_us=25.0,
            shots=2,
            setup_s=5.0e-6,
            readout_reset_s=3.0e-6,
            resource_occupied_s=70.0e-6,
        ),
    )

    native_jobs = normalize_jobs_native(
        cfg,
        [JobSpec(job_id=7, pipeline=DQC_ONLY_PIPELINE, dqc_pubs=pubs)],
    )

    meta = native_jobs[0].meta
    assert meta["dqc_pub_count"] == 2
    assert meta["dqc_total_shots"] == 5
    assert meta["dqc_pub_shots_homogeneous"] is False
    assert math.isclose(meta["qec_protected_lifetime_total_s"], 80.0e-6)
    assert math.isclose(meta["dqc_qec_protected_total_s"], 80.0e-6)
    assert math.isclose(meta["dqc_active_exec_total_s"], 80.0e-6)
    assert math.isclose(meta["dqc_resource_occupied_total_s"], 109.0e-6)
    by_stage = {task.stage: task for task in native_jobs[0].tasks}
    assert by_stage["DQC_CTRL_STAGE"].meta["dqc_batch_exec_units"] == 5
    assert math.isclose(by_stage["DQC_CTRL_STAGE"].meta["dqc_batch_pred_s"], 109.0e-6)
    assert math.isclose(by_stage["DQC"].duration_s, 80.0e-6)


def test_native_qec_config_carries_windowed_decoder_knobs() -> None:
    cfg = normalize_qec_config(
        QECConfig(
            enabled=True,
            model="predictive_windowed_qec",
            decoder="bp_lsd",
            window_rounds=9,
            overlap_rounds=3,
            commit_delay_rounds=2,
            parallel_windows=4,
            speculation_accuracy=0.75,
            misprediction_penalty_s=7e-6,
            decoder_timeout_s=25e-6,
            bp_osd_order=2,
            check_weight=6,
            variable_degree=4,
        )
    )

    assert cfg.model == "predictive_windowed_qec"
    assert cfg.decoder == "bp_lsd"
    assert cfg.window_rounds == 9
    assert cfg.overlap_rounds == 3
    assert cfg.commit_delay_rounds == 2
    assert cfg.parallel_windows == 4
    assert cfg.speculation_accuracy == 0.75
    assert cfg.misprediction_penalty_s == 7e-6
    assert cfg.decoder_timeout_s == 25e-6
    assert cfg.bp_osd_order == 2
    assert cfg.check_weight == 6
    assert cfg.variable_degree == 4


def test_native_configs_carry_subroutine_state_of_art_knobs() -> None:
    compilation = normalize_compilation_config(
        CompilationConfig(
            enabled=True,
            variant="controlled_error",
            routing_heuristic="rl_routing",
            compile_error_budget=0.02,
            max_depth=1200,
            max_2q_gate_count=2400,
            target_basis_size=6,
            approximation_level=0.15,
            calibration_change_rate=0.04,
            parameter_only_recompile=True,
            topology_signature="heavy_hex",
            calibration_signature="cal-a",
            structure_signature="ansatz-b",
            output_depth_factor=0.8,
            output_2q_gate_factor=0.7,
            accelerator_mode="batch_gpu",
            compile_workers=8,
        )
    )
    qem = normalize_qem_config(
        QEMConfig(
            enabled=True,
            variant="pec",
            sample_overhead=3.0,
            variance_overhead=4.0,
            bias_reduction=0.6,
            dynamic_circuit=True,
            logical_qem=True,
            logical_noise_scale=0.4,
        )
    )
    cutting = normalize_cutting_config(
        CircuitCuttingConfig(
            enabled=True,
            qpd_gamma=6.0,
            max_gamma=4.0,
            cut_search_timeout_s=0.1,
            max_backjumps=16,
            distributed_reconstruction=True,
            reconstruction_workers=4,
            shot_allocation_strategy="qpd_weighted",
        )
    )

    assert compilation.routing_heuristic == "rl_routing"
    assert compilation.compile_error_budget == 0.02
    assert compilation.max_depth == 1200
    assert compilation.accelerator_mode == "batch_gpu"
    assert compilation.compile_workers == 8
    assert qem.sample_overhead == 3.0
    assert qem.variance_overhead == 4.0
    assert qem.dynamic_circuit is True
    assert qem.logical_qem is True
    assert cutting.qpd_gamma == 6.0
    assert cutting.max_gamma == 4.0
    assert cutting.reconstruction_workers == 4
    assert cutting.shot_allocation_strategy == "qpd_weighted"


def test_quality_contract_json_round_trip_and_source_ordinals() -> None:
    native_job = _normalize_quality_job(_quality_job())
    contract = native_job.quality_load_shedding

    assert contract is not None
    assert contract.schema_version == 1
    assert contract.formula_id == "hybridqc.post_qa_load_shedding"
    assert contract.formula_version == 1
    assert tuple(native_job.tasks[index].stage for index in contract.qa_source_task_ordinals) == (
        "QA_CTRL_PROGRAM",
        "QA",
        "QA_CTRL_READOUT",
        "RECV_QA",
    )
    assert tuple(native_job.tasks[index].stage for index in contract.dqc_source_task_ordinals) == (
        "SEND_DQC",
        "DQC_CTRL_STAGE",
        "DQC",
    )
    encoded = json.loads(json.dumps(native_job.to_dict(), sort_keys=True))
    assert native_interface.NativeJobSpec.from_dict(encoded) == native_job


def test_quality_contract_records_first_pending_pre_dqc_probe() -> None:
    native_job = _normalize_quality_job(
        _quality_job(),
        compilation=CompilationConfig(enabled=True),
    )
    contract = native_job.quality_load_shedding

    assert contract is not None
    probe = contract.first_pending_pre_dqc_probe_ordinal
    assert probe is not None
    assert native_job.tasks[probe].stage == "COMPILATION_ANALYZE"
    assert contract.qa_source_task_ordinals[-1] < probe < contract.dqc_source_task_ordinals[0]


def test_quality_contract_requires_first_canonical_source_sequence() -> None:
    for authority in ("qa", "dqc"):
        encoded = _normalize_quality_job(_quality_job()).to_dict()
        contract = encoded["quality_load_shedding"]
        field = f"{authority}_source_task_ordinals"
        ordinals = contract[field]
        insert_at = contract["dqc_source_task_ordinals"][0]
        duplicates = copy.deepcopy([encoded["tasks"][index] for index in ordinals])
        encoded["tasks"][insert_at:insert_at] = duplicates
        contract["dqc_source_task_ordinals"] = [
            ordinal + len(duplicates) for ordinal in contract["dqc_source_task_ordinals"]
        ]
        if authority == "qa":
            contract[field] = list(range(insert_at, insert_at + len(duplicates)))
        with pytest.raises(ValueError, match="canonical"):
            native_interface.NativeJobSpec.from_dict(encoded)


def test_quality_contract_requires_first_canonical_probe() -> None:
    for omit in (True, False):
        encoded = _normalize_quality_job(
            _quality_job(), compilation=CompilationConfig(enabled=True)
        ).to_dict()
        contract = encoded["quality_load_shedding"]
        probe = contract["first_pending_pre_dqc_probe_ordinal"]
        assert probe is not None
        if omit:
            contract["first_pending_pre_dqc_probe_ordinal"] = None
        else:
            encoded["tasks"].insert(probe + 1, copy.deepcopy(encoded["tasks"][probe]))
            contract["dqc_source_task_ordinals"] = [
                ordinal + 1 for ordinal in contract["dqc_source_task_ordinals"]
            ]
            contract["first_pending_pre_dqc_probe_ordinal"] = probe + 1
        with pytest.raises(ValueError, match="canonical"):
            native_interface.NativeJobSpec.from_dict(encoded)


def test_quality_contract_rejects_every_malformed_derived_fact() -> None:
    field_names = _normalize_quality_job(_quality_job()).to_dict()["quality_load_shedding"][
        "derived_facts"
    ]
    for field_name in field_names:
        encoded = _normalize_quality_job(_quality_job()).to_dict()
        derived = encoded["quality_load_shedding"]["derived_facts"]
        value = derived[field_name]
        derived[field_name] = (
            not value if type(value) is bool else value + (1 if type(value) is int else 0.25)
        )
        with pytest.raises((TypeError, ValueError), match=field_name):
            native_interface.NativeJobSpec.from_dict(encoded)


def test_quality_contract_rejects_invalid_source_ordinals() -> None:
    for field_name, value in [
        ("qa_source_task_ordinals", [2, 2, 4, 5]),
        ("qa_source_task_ordinals", [2, 3, 5, 6]),
        ("qa_source_task_ordinals", [2, 4, 3, 5]),
        ("qa_source_task_ordinals", [1, 2, 3, 4]),
        ("qa_source_task_ordinals", [2, 3, 4, 10_000]),
        ("dqc_source_task_ordinals", [8, 8, 10]),
        ("dqc_source_task_ordinals", [10, 9, 8]),
        ("dqc_source_task_ordinals", [7, 9, 10]),
        ("dqc_source_task_ordinals", [8, 9, 10_000]),
    ]:
        encoded = _normalize_quality_job(_quality_job()).to_dict()
        encoded["quality_load_shedding"][field_name] = value
        with pytest.raises((TypeError, ValueError), match=r"ordinal|source|stage|range"):
            native_interface.NativeJobSpec.from_dict(encoded)


def test_quality_generated_work_has_exact_source_bound_four_stage_closure() -> None:
    native_job = _normalize_quality_job(_quality_job(qa_shots=1))
    contract = native_job.quality_load_shedding

    assert contract is not None
    assert contract.derived_facts.extra_reads > 0
    assert tuple(task.stage for task in contract.generated_tasks) == (
        "QA_CTRL_PROGRAM",
        "QA",
        "QA_CTRL_READOUT",
        "RECV_QA",
    )
    assert tuple(task.stage for task in native_job.tasks) == FULL_PIPELINE
    for generated, source_ordinal in zip(
        contract.generated_tasks,
        contract.qa_source_task_ordinals,
        strict=True,
    ):
        source = native_job.tasks[source_ordinal]
        assert generated.stage == source.stage
        assert generated.device == source.device
        assert generated.stage_id == source.stage_id
        assert generated.device_base_id == source.device_base_id
        assert math.isfinite(generated.duration_s) and generated.duration_s >= 0.0
        assert math.isfinite(generated.mem_gb) and generated.mem_gb >= 0.0
    assert not any(
        key.startswith("route_") for task in contract.generated_tasks[:-1] for key in task.meta
    )
    assert all(
        contract.generated_tasks[-1].meta.get(key)
        for key in ("route_src", "route_dst", "route_mode")
    )


def test_quality_generated_work_is_absent_exactly_for_zero_extra_reads() -> None:
    native_job = _normalize_quality_job(_quality_job(qa_shots=4))
    contract = native_job.quality_load_shedding

    assert contract is not None
    assert contract.derived_facts.extra_reads == 0
    assert contract.generated_tasks == ()

    malformed = native_job.to_dict()
    positive = _normalize_quality_job(_quality_job(qa_shots=1)).to_dict()
    malformed["quality_load_shedding"]["generated_tasks"] = positive["quality_load_shedding"][
        "generated_tasks"
    ]
    with pytest.raises(ValueError, match="generated_tasks"):
        native_interface.NativeJobSpec.from_dict(malformed)


def test_quality_generated_work_rejects_source_identity_and_route_mutations() -> None:
    native_job = _normalize_quality_job(_quality_job(qa_shots=1))
    malformed = native_job.to_dict()
    malformed["quality_load_shedding"]["generated_tasks"][1]["device"] = "CPU"
    with pytest.raises(ValueError, match=r"generated_tasks|source"):
        native_interface.NativeJobSpec.from_dict(malformed)
    for index, meta in (
        (0, {"bind_base": "QA", "route_src": None}),
        (0, {"bind_base": "QA", "route_src": "QA"}),
        (3, {"bind_base": "CPU", "route_src": "QA", "route_dst": "CPU"}),
    ):
        malformed = native_job.to_dict()
        contract = malformed["quality_load_shedding"]
        malformed["tasks"][contract["qa_source_task_ordinals"][index]]["meta"] = meta
        contract["generated_tasks"][index]["meta"] = meta
        with pytest.raises(ValueError, match="route"):
            native_interface.NativeJobSpec.from_dict(malformed)


def test_quality_contract_rejects_unknown_coercive_nonfinite_and_wide_values() -> None:
    for path, value in [
        (("quality_load_shedding", "surprise"), 1),
        (("quality_load_shedding", "raw_facts", "surprise"), 1),
        (("quality_load_shedding", "raw_facts", "qa_success_p_raw"), "0.5"),
        (("quality_load_shedding", "raw_facts", "qa_shots"), True),
        (("quality_load_shedding", "raw_facts", "target_confidence_raw"), float("inf")),
        (("quality_load_shedding", "qa_source_task_ordinals", 0), True),
        (("quality_load_shedding", "dqc_source_task_ordinals", 0), 1 << 63),
        (("quality_load_shedding", "generated_tasks", 0, "stage_id"), 1 << 31),
        (("quality_load_shedding", "generated_tasks", 0, "meta", "surprise"), "nope"),
        (("job_id",), "70"),
        (("arrive_time_s",), "0.0"),
        (("workload",), 7),
        (("tasks", 10, "device"), 7),
        (("tasks", 10, "duration_s"), float("inf")),
        (("tasks", 10, "qubits"), 1 << 63),
        (("tasks", 10, "stage_id"), 1 << 31),
        (("tasks", 10, "payload_bytes"), False),
        (("tasks", 10, "meta"), []),
    ]:
        encoded = _normalize_quality_job(_quality_job()).to_dict()
        target = encoded
        for key in path[:-1]:
            target = target[key]
        target[path[-1]] = value
        with pytest.raises((TypeError, ValueError)):
            native_interface.NativeJobSpec.from_dict(encoded)


def test_quality_contract_float_source_equality_is_signed_zero_exact() -> None:
    encoded = _normalize_quality_job(_quality_job()).to_dict()
    encoded["quality_load_shedding"]["generated_tasks"][0]["mem_gb"] = -0.0

    with pytest.raises(ValueError, match="source"):
        native_interface.NativeJobSpec.from_dict(encoded)


def test_quality_contract_raw_facts_are_closed_over_canonical_job_metadata() -> None:
    native_job = _normalize_quality_job(_quality_job())
    aliases = {"dqc_pub_count": "dqc_num_circuits", "dqc_shots_per_pub": "dqc_shots"}
    fields = "qa_success_p qa_shots qa_baseline_shots qa_logical_qubits dqc_logical_qubits dqc_shots dqc_num_circuits dqc_pub_count dqc_shots_per_pub"
    for field_name in fields.split():
        canonical = aliases.get(field_name, field_name)
        malformed = native_job.to_dict()
        value = malformed["meta"][canonical]
        malformed["meta"][field_name] = value + 1 if type(value) is int else value + 0.01
        with pytest.raises(ValueError, match=field_name):
            native_interface.NativeJobSpec.from_dict(malformed)


def test_quality_contract_calibrates_missing_probability_without_mutating_input() -> None:
    source = _quality_job(p1=None)
    before = copy.deepcopy(source)
    native_job = _normalize_quality_job(source)
    contract = native_job.quality_load_shedding

    assert contract is not None
    assert contract.raw_facts.qa_success_p_source == "calibrated"
    assert native_job.meta["qa_success_p_source"] == "calibrated"
    assert math.isfinite(native_job.meta["qa_success_p"])
    assert source == before

    malformed = native_job.to_dict()
    malformed["meta"]["qa_success_p"] = 0.75
    malformed["quality_load_shedding"]["raw_facts"]["qa_success_p_raw"] = 0.75
    derived = malformed["quality_load_shedding"]["derived_facts"]
    derived.update(
        qa_success_p_clamped=0.5,
        required_reads=2,
        penalized_target_reads=2,
        extra_reads=1,
        relative_amplification=2.0,
    )
    with pytest.raises(ValueError, match="calibrated"):
        native_interface.NativeJobSpec.from_dict(malformed)


def test_quality_contract_preserves_finite_out_of_range_raw_target() -> None:
    native_job = _normalize_quality_job(
        _quality_job(), BacklogAwareLoadSheddingModel(target_confidence=2.0)
    )
    contract = native_job.quality_load_shedding

    assert contract is not None
    assert contract.raw_facts.target_confidence_raw == 2.0
    assert contract.derived_facts.target_confidence_clamped == 1.0 - 1e-9


def test_quality_generated_task_preserves_complete_source_metadata() -> None:
    from hybridqc.native.lowering.quality import _quality_generated_task

    source = native_interface.NativeStageTask(
        stage="QA",
        device="QA_0",
        duration_s=0.5,
        qubits=128,
        meta={
            "bind_base": "QA",
            "bind_exact_device": True,
            "qa_shots": 17,
            "custom_authority": {"lane": 2},
        },
    )

    generated = _quality_generated_task(source, 1.25)

    assert generated.duration_s == 1.25
    assert generated.meta == source.meta


def test_quality_contract_is_absent_for_disabled_threshold_and_sample_modes() -> None:
    for mode in ("disabled", "threshold", "sample"):
        native_job = _normalize_quality_job(
            _quality_job(), native_interface.NativeQualityConfig(enabled=True, mode=mode)
        )
        assert native_job.quality_load_shedding is None
        assert "quality_load_shedding" not in native_job.to_dict()
        assert tuple(task.stage for task in native_job.tasks) == FULL_PIPELINE


def test_quality_contract_is_absent_for_ineligible_pipeline() -> None:
    source = JobSpec(job_id=77, pipeline=DQC_ONLY_PIPELINE, meta={"qa_success_p": 0.5})
    native_job = _normalize_quality_job(source)

    assert native_job.quality_load_shedding is None
    assert "quality_load_shedding" not in native_job.to_dict()
    assert tuple(task.stage for task in native_job.tasks) == DQC_ONLY_PIPELINE


def test_disabled_quality_conversion_is_byte_identical_to_absent_quality() -> None:
    source = _quality_job()
    graph = make_default_hcu_graph(cpu_num_devices=1, gpu_num_devices=1)
    absent = normalize_jobs(
        [copy.deepcopy(source)],
        graph=graph,
        qa_model=DWaveQAModel(),
        dqc_model=IBMDQCModel(),
    )[0].to_dict()
    disabled = normalize_jobs(
        [copy.deepcopy(source)],
        graph=graph,
        qa_model=DWaveQAModel(),
        dqc_model=IBMDQCModel(),
        quality_cfg=native_interface.NativeQualityConfig(enabled=True, mode="disabled"),
    )[0].to_dict()

    assert json.dumps(disabled, sort_keys=True) == json.dumps(absent, sort_keys=True)


def test_quality_conversion_is_input_order_invariant_per_job() -> None:
    jobs = [_quality_job(81, p1=0.2), _quality_job(82, p1=0.4)]
    graph = graph_with_replicas(
        make_default_hcu_graph(cpu_num_devices=1, gpu_num_devices=1),
        {"QA": 1, "DQC": 1},
    )
    quality = BacklogAwareLoadSheddingModel(target_confidence=0.8, size_penalty_alpha=0.1)
    compilation = CompilationConfig(enabled=True, cache_hit_rate=0.5)
    options = dict(
        graph=graph,
        qa_model=DWaveQAModel(),
        dqc_model=IBMDQCModel(),
        quality_cfg=quality,
        compilation_cfg=compilation,
        sim_seed=1,
    )
    forward = normalize_jobs(copy.deepcopy(jobs), **options)
    reverse = normalize_jobs(list(reversed(copy.deepcopy(jobs))), **options)

    def encode(items):
        return {
            job.job_id: json.dumps(job.to_dict(), sort_keys=True, separators=(",", ":"))
            for job in items
        }

    assert encode(reverse) == encode(forward)


def test_quality_conversion_does_not_choose_branch_or_mutate_pipeline(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    source = _quality_job(83, qa_shots=1)
    before = copy.deepcopy(source)

    class NoDrawRandom:
        def __init__(self, *_args, **_kwargs):
            pass

        def random(self):
            raise AssertionError("conversion must not draw a quality RNG")

    monkeypatch.setattr(random, "Random", NoDrawRandom)
    native_job = _normalize_quality_job(source)

    assert source == before
    assert tuple(task.stage for task in native_job.tasks) == FULL_PIPELINE
    assert [task.stage for task in native_job.tasks].count("DQC") == 1
    assert native_job.quality_load_shedding is not None
    assert native_job.quality_load_shedding.generated_tasks


def test_compilation_conversion_preserves_unresolved_uncached_chain_without_rng_draw(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    source = JobSpec(
        job_id=84,
        pipeline=DQC_ONLY_PIPELINE,
        dqc_logical_qubits=32,
        dqc_depth=1200,
        dqc_num_circuits=2,
        dqc_shots=100,
    )
    before = copy.deepcopy(source)
    compilation = CompilationConfig(
        enabled=True,
        cache_enabled=True,
        cache_hit_rate=0.5,
        cache_hit_factor=0.25,
    )

    class NoDrawRandom:
        def __init__(self, *_args, **_kwargs):
            pass

        def random(self):
            raise AssertionError("conversion must not resolve a compilation cache outcome")

    monkeypatch.setattr(random, "Random", NoDrawRandom)
    native_job = normalize_jobs(
        [source],
        graph=make_default_hcu_graph(cpu_num_devices=1, gpu_num_devices=1),
        qa_model=DWaveQAModel(),
        dqc_model=IBMDQCModel(),
        compilation_cfg=compilation,
        sim_seed=11,
    )[0]

    assert source == before
    chain = [task for task in native_job.tasks if task.stage.startswith("COMPILATION_")]
    assert [task.stage for task in chain] == [
        "COMPILATION_ANALYZE",
        "COMPILATION_ROUTE",
        "COMPILATION_IR_TX",
    ]
    assert chain[0].meta["compilation_chain_start"] is True
    assert chain[-1].meta["compilation_chain_end"] is True
    assert {task.meta["compilation_chain_key"] for task in chain} == {1}
    assert all(
        math.isclose(
            task.duration_s,
            float(task.meta["compilation_uncached_duration_s"]),
            rel_tol=0.0,
            abs_tol=0.0,
        )
        for task in chain[:2]
    )
    assert chain[-1].meta["compilation_uncached_duration_s"] == 0.0
