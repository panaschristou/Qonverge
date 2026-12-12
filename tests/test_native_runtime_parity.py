from __future__ import annotations

import copy

from hybridqc.hcu.links import HCUEdge
from hybridqc.simulator.engine import FIFOPolicy, SimConfig, run_policy_once
from hybridqc.subroutines.compilation import CompilationConfig
from hybridqc.subroutines.circuit_cutting import CircuitCuttingConfig
from hybridqc.hcu.runtime_profiles import ControlRuntimeModel, DWaveQAModel, IBMDQCModel
from hybridqc.subroutines.qec import QECConfig
from hybridqc.subroutines.qem import QEMConfig
from hybridqc.hcu.topology import make_default_hcu_graph
from hybridqc.hcu.topology import HCUCompleteGraph
from hybridqc.simulator.workloads.spec import JobSpec
from hybridqc.simulator.workloads.profiles import DQC_ONLY_PIPELINE, FULL_PIPELINE
from hybridqc.native import (
    build_native_config,
    native_available,
    normalize_jobs,
    normalize_jobs_native,
    prepare_inputs,
    prepare_inputs_from_jobs,
    simulate_once,
)
from hybridqc.native.fallback import simulate_once as simulate_once_fallback


def _interval_qec_jobs(n: int = 1) -> list[JobSpec]:
    return [
        JobSpec(
            job_id=i + 1,
            pipeline=DQC_ONLY_PIPELINE,
            dqc_num_circuits=1,
            dqc_shots=1,
            dqc_circuit_len_us=5.0,
            dqc_logical_qubits=4,
            arrive_time_s=0.0,
        )
        for i in range(n)
    ]


def _build_case(
    jobs: list[JobSpec],
    *,
    qec: QECConfig,
    compilation: CompilationConfig,
    cutting: CircuitCuttingConfig,
    qem: QEMConfig,
):
    graph = make_default_hcu_graph(cpu_num_devices=2, gpu_num_devices=1)
    qa_model = DWaveQAModel()
    dqc_model = IBMDQCModel(subjob_overhead_s=0.05)
    sim_cfg = SimConfig(seed=3)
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
    assert rs.total_time_s == py.total_time_s
    assert rs.makespan_mean_s == py.makespan_mean_s
    assert rs.makespan_p95_s == py.makespan_p95_s


def test_rust_runtime_matches_python_fallback_subroutine_case() -> None:
    if not native_available():
        return
    jobs = [
        JobSpec(
            job_id=i + 1,
            pipeline=DQC_ONLY_PIPELINE,
            dqc_depth=1200,
            dqc_num_circuits=16,
            dqc_shots=200,
            dqc_logical_qubits=32,
            param_count=64,
            arrive_time_s=0.0,
        )
        for i in range(8)
    ]
    cfg, native_jobs = _build_case(
        jobs,
        qec=QECConfig(
            enabled=True,
            model="fluid_dynamic",
            decoder="union_find",
            code_family="qldpc_hgp",
            code_distance=5,
        ),
        compilation=CompilationConfig(enabled=True, compile_device="GPU"),
        cutting=CircuitCuttingConfig(
            enabled=True,
            optimizer_device="CPU",
            reconstruction_device="GPU",
            scheduling_mode="multiplier_only",
        ),
        qem=QEMConfig(enabled=True, calibration_device="CPU", apply_device="GPU"),
    )
    py = simulate_once_fallback(cfg, native_jobs)
    rs = simulate_once(cfg, native_jobs, allow_python_fallback=False)
    assert rs.total_time_s == py.total_time_s
    assert rs.makespan_mean_s == py.makespan_mean_s
    assert rs.makespan_p95_s == py.makespan_p95_s


def test_rust_runtime_matches_canonical_full_stage_qec_case() -> None:
    if not native_available():
        return
    jobs = [
        JobSpec(
            job_id=1,
            pipeline=DQC_ONLY_PIPELINE,
            dqc_depth=1800,
            dqc_num_circuits=24,
            dqc_shots=256,
            dqc_logical_qubits=49,
            param_count=96,
            arrive_time_s=0.0,
        )
    ]
    qec = QECConfig(
        enabled=True,
        model="full_stage",
        decoder="mwpm",
        code_family="surface_rotated",
        code_distance=9,
        rounds=100,
    )
    compilation = CompilationConfig(enabled=False)
    cutting = CircuitCuttingConfig(enabled=False)
    qem = QEMConfig(enabled=False)
    graph = make_default_hcu_graph(cpu_num_devices=2, gpu_num_devices=1)
    qa_model = DWaveQAModel()
    dqc_model = IBMDQCModel(subjob_overhead_s=0.05)
    sim_cfg = SimConfig(seed=3)
    policy = FIFOPolicy()
    control = ControlRuntimeModel()
    canonical = run_policy_once(
        graph=graph,
        qa_model=qa_model,
        dqc_model=dqc_model,
        sim_cfg=sim_cfg,
        jobs=jobs,
        policy=policy,
        static_load=True,
        qec=qec,
        compilation=compilation,
        cutting=cutting,
        qem=qem,
        control_runtime=control,
    )
    cfg, native_jobs = _build_case(
        jobs,
        qec=qec,
        compilation=compilation,
        cutting=cutting,
        qem=qem,
    )
    prepared = prepare_inputs(cfg, native_jobs)
    rs = simulate_once(cfg, native_jobs, allow_python_fallback=False, prepared_inputs=prepared)
    assert abs(rs.total_time_s - canonical["total_time_s"]) < 1e-5
    assert "typed_full_stage_qec" in rs.notes
    assert "typed_qec_queue_events" in rs.notes
    assert "typed_qec_metrics" in rs.notes
    assert "typed_qec_buffers" in rs.notes
    assert abs(rs.stage_service_time_s.get("DQC", 0.0) - canonical["stage_service_time"].get("DQC", 0.0)) < 1e-9
    assert abs(
        rs.stage_service_time_s.get("QEC_SYNDROME_TX", 0.0)
        - canonical["stage_service_time"].get("QEC_SYNDROME_TX", 0.0)
    ) < 5e-6


def test_rust_runtime_matches_canonical_full_stage_qec_multi_job_case() -> None:
    if not native_available():
        return
    jobs = [
        JobSpec(
            job_id=i + 1,
            pipeline=DQC_ONLY_PIPELINE,
            dqc_depth=1400 + 100 * i,
            dqc_num_circuits=12,
            dqc_shots=256,
            dqc_logical_qubits=36,
            arrive_time_s=0.0,
        )
        for i in range(3)
    ]
    qec = QECConfig(
        enabled=True,
        model="full_stage",
        decoder="mwpm",
        code_family="surface_rotated",
        code_distance=7,
        rounds=25,
    )
    compilation = CompilationConfig(enabled=False)
    cutting = CircuitCuttingConfig(enabled=False)
    qem = QEMConfig(enabled=False)
    graph = make_default_hcu_graph(cpu_num_devices=2, gpu_num_devices=1)
    qa_model = DWaveQAModel()
    dqc_model = IBMDQCModel(subjob_overhead_s=0.05)
    sim_cfg = SimConfig(seed=3)
    policy = FIFOPolicy()
    control = ControlRuntimeModel()
    canonical = run_policy_once(
        graph=graph,
        qa_model=qa_model,
        dqc_model=dqc_model,
        sim_cfg=sim_cfg,
        jobs=copy.deepcopy(jobs),
        policy=policy,
        static_load=True,
        qec=qec,
        compilation=compilation,
        cutting=cutting,
        qem=qem,
        control_runtime=control,
    )
    cfg, native_jobs = _build_case(
        copy.deepcopy(jobs),
        qec=qec,
        compilation=compilation,
        cutting=cutting,
        qem=qem,
    )
    prepared = prepare_inputs(cfg, native_jobs)
    rs = simulate_once(cfg, native_jobs, allow_python_fallback=False, prepared_inputs=prepared)

    assert abs(rs.total_time_s - canonical["total_time_s"]) < 1e-5
    assert "typed_full_stage_qec" in rs.notes
    assert "typed_qec_queue_events" in rs.notes
    assert "typed_qec_metrics" in rs.notes
    assert "typed_qec_buffers" in rs.notes
    assert abs(rs.makespan_p95_s - canonical["makespan_p95_s"]) < 1e-5
    assert abs(
        rs.stage_service_time_s.get("QEC_DECODE", 0.0)
        - canonical["stage_service_time"].get("QEC_DECODE", 0.0)
    ) < 5e-6


def test_rust_raw_job_lowering_matches_python_lowering_baseline() -> None:
    if not native_available():
        return
    jobs = [JobSpec(job_id=i + 1, pipeline=FULL_PIPELINE, arrive_time_s=0.0) for i in range(4)]
    cfg, native_jobs = _build_case(
        jobs,
        qec=QECConfig(enabled=False),
        compilation=CompilationConfig(enabled=False),
        cutting=CircuitCuttingConfig(enabled=False),
        qem=QEMConfig(enabled=False),
    )
    lowered = normalize_jobs_native(cfg, jobs)
    assert [j.to_dict() for j in lowered] == [j.to_dict() for j in native_jobs]
    prepared = prepare_inputs_from_jobs(cfg, jobs)
    rs = simulate_once(cfg, [], allow_python_fallback=False, prepared_inputs=prepared)
    py = simulate_once_fallback(cfg, native_jobs)
    assert rs.total_time_s == py.total_time_s


def test_rust_raw_job_lowering_matches_python_lowering_subroutine_case() -> None:
    if not native_available():
        return
    jobs = [
        JobSpec(
            job_id=i + 1,
            pipeline=DQC_ONLY_PIPELINE,
            dqc_depth=1200,
            dqc_num_circuits=16,
            dqc_shots=200,
            dqc_logical_qubits=32,
            param_count=64,
            arrive_time_s=0.0,
        )
        for i in range(4)
    ]
    cfg, native_jobs = _build_case(
        jobs,
        qec=QECConfig(
            enabled=True,
            model="fluid_dynamic",
            decoder="union_find",
            code_family="qldpc_hgp",
            code_distance=5,
        ),
        compilation=CompilationConfig(enabled=True, compile_device="GPU"),
        cutting=CircuitCuttingConfig(
            enabled=True,
            optimizer_device="CPU",
            reconstruction_device="GPU",
            scheduling_mode="multiplier_only",
        ),
        qem=QEMConfig(enabled=True, calibration_device="CPU", apply_device="GPU"),
    )
    lowered = normalize_jobs_native(cfg, jobs)
    assert [j.to_dict() for j in lowered] == [j.to_dict() for j in native_jobs]
    prepared = prepare_inputs_from_jobs(cfg, jobs)
    rs = simulate_once(cfg, [], allow_python_fallback=False, prepared_inputs=prepared)
    py = simulate_once_fallback(cfg, native_jobs)
    assert rs.total_time_s == py.total_time_s


def test_rust_raw_job_lowering_uses_replicas_for_architecture_sweeps() -> None:
    if not native_available():
        return
    base_graph = make_default_hcu_graph(cpu_num_devices=2, gpu_num_devices=1)
    graph = graph_with_replicas(base_graph, {"DQC_CTRL": 3, "DQC": 3}, allow_qpu_link=False)
    jobs = [
        JobSpec(
            job_id=i + 1,
            pipeline=DQC_ONLY_PIPELINE,
            dqc_depth=1800,
            dqc_num_circuits=24,
            dqc_shots=256,
            dqc_logical_qubits=49,
            param_count=96,
            arrive_time_s=0.0,
        )
        for i in range(8)
    ]
    qa_model = DWaveQAModel()
    dqc_model = IBMDQCModel(subjob_overhead_s=0.05)
    sim_cfg = SimConfig(seed=3)
    policy = FIFOPolicy()
    control = ControlRuntimeModel()
    compilation = CompilationConfig(enabled=True, compile_device="GPU")
    cutting = CircuitCuttingConfig(enabled=False)
    qem = QEMConfig(enabled=False)
    cfg = build_native_config(
        graph=graph,
        sim_cfg=sim_cfg,
        policy=policy,
        qa_model=qa_model,
        dqc_model=dqc_model,
        control_runtime=control,
        compilation_cfg=compilation,
        qem_cfg=qem,
        cutting_cfg=cutting,
        qec_cfg=QECConfig(enabled=False),
    )
    native_jobs = normalize_jobs(
        copy.deepcopy(jobs),
        graph=graph,
        qa_model=qa_model,
        dqc_model=dqc_model,
        control_runtime=control,
        compilation_cfg=compilation,
        cutting_cfg=cutting,
        qem_cfg=qem,
        qec_cfg=QECConfig(enabled=False),
        policy=policy,
        sim_seed=3,
    )
    lowered = normalize_jobs_native(cfg, copy.deepcopy(jobs))
    assert [j.to_dict() for j in lowered] == [j.to_dict() for j in native_jobs]
    dqc_devices = {task.device for job in lowered for task in job.tasks if task.stage == "DQC"}
    ctrl_devices = {task.device for job in lowered for task in job.tasks if task.stage == "DQC_CTRL_STAGE"}
    assert any(name != "DQC" for name in dqc_devices)
    assert any(name != "DQC_CTRL" for name in ctrl_devices)
    prepared = prepare_inputs_from_jobs(cfg, copy.deepcopy(jobs))
    rs = simulate_once(cfg, [], allow_python_fallback=False, prepared_inputs=prepared)
    py = simulate_once_fallback(cfg, native_jobs)
    assert rs.total_time_s == py.total_time_s


def test_rust_raw_job_lowering_matches_python_with_qpu_direct_routing() -> None:
    if not native_available():
        return
    graph = _graph_with_qpu_link()
    jobs = [
        JobSpec(
            job_id=i + 1,
            pipeline=DQC_ONLY_PIPELINE,
            dqc_depth=900,
            dqc_num_circuits=8,
            dqc_shots=128,
            dqc_logical_qubits=24,
            arrive_time_s=0.0,
        )
        for i in range(3)
    ]
    qa_model = DWaveQAModel()
    dqc_model = IBMDQCModel(subjob_overhead_s=0.05)
    sim_cfg = SimConfig(seed=7)
    policy = FIFOPolicy()
    control = ControlRuntimeModel(control_variant="qpu_direct")
    compilation = CompilationConfig(enabled=False)
    cutting = CircuitCuttingConfig(enabled=False)
    qem = QEMConfig(enabled=False)
    qec = QECConfig(enabled=False)
    cfg = build_native_config(
        graph=graph,
        sim_cfg=sim_cfg,
        policy=policy,
        qa_model=qa_model,
        dqc_model=dqc_model,
        control_runtime=control,
        compilation_cfg=compilation,
        qem_cfg=qem,
        cutting_cfg=cutting,
        qec_cfg=qec,
    )
    native_jobs = normalize_jobs(
        copy.deepcopy(jobs),
        graph=graph,
        qa_model=qa_model,
        dqc_model=dqc_model,
        control_runtime=control,
        compilation_cfg=compilation,
        cutting_cfg=cutting,
        qem_cfg=qem,
        qec_cfg=qec,
        policy=policy,
        sim_seed=7,
    )
    lowered = normalize_jobs_native(cfg, copy.deepcopy(jobs))
    assert [j.to_dict() for j in lowered] == [j.to_dict() for j in native_jobs]

    send_tasks = [task for job in lowered for task in job.tasks if task.stage == "SEND_DQC"]
    assert {task.meta["route_src"] for task in send_tasks} == {"QA"}
    assert {task.meta["route_dst"] for task in send_tasks} == {"DQC"}

    prepared = prepare_inputs_from_jobs(cfg, copy.deepcopy(jobs))
    rs = simulate_once(cfg, [], allow_python_fallback=False, prepared_inputs=prepared)
    py = simulate_once_fallback(cfg, native_jobs)
    assert rs.total_time_s == py.total_time_s

def graph_with_replicas(graph, replicas, *, allow_qpu_link=False):
    """Replicate nodes and their incident links on the synthetic test graph."""
    from dataclasses import replace

    nodes = dict(graph.nodes)
    variants = {name: [name] for name in nodes}
    for name, count in replicas.items():
        for i in range(1, count + 1):
            key = f"{name}_{i}"
            nodes[key] = replace(graph.nodes[name], name=key)
            variants[name].append(key)
    edges = {
        (a, b): replace(edge, src=a, dst=b)
        for (u, v), edge in graph.edges.items()
        if allow_qpu_link or {u, v} != {"QA", "DQC"}
        for a in variants[u] for b in variants[v]
    }
    return HCUCompleteGraph(nodes=nodes, edges=edges)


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
