from __future__ import annotations

import math

from hybridqc.simulator.engine import FIFOPolicy, HCUGraphSim, SimConfig
from hybridqc.subroutines.compilation import CompilationConfig
from hybridqc.subroutines.circuit_cutting import CircuitCuttingConfig
from hybridqc.hcu.links import HCUEdge
from hybridqc.hcu.runtime_profiles import ControlRuntimeModel, DWaveQAModel, IBMDQCModel
from hybridqc.subroutines.qec import QECConfig
from hybridqc.subroutines.qem import QEMConfig
from hybridqc.hcu.topology import HCUCompleteGraph, make_default_hcu_graph
from hybridqc.simulator.workloads.spec import DQCPubSpec, JobSpec
from hybridqc.simulator.workloads.profiles import DQC_ONLY_PIPELINE, FULL_PIPELINE
from hybridqc.native import build_native_config, native_available, normalize_jobs_native
from hybridqc.native.job_lowering import normalize_jobs
from hybridqc.native.config import (
    normalize_compilation_config,
    normalize_cutting_config,
    normalize_qec_config,
    normalize_qem_config,
)


def _run_python_job(
    job: JobSpec,
    *,
    graph: HCUCompleteGraph,
    control_runtime: ControlRuntimeModel = ControlRuntimeModel(),
    compilation: CompilationConfig | None = None,
    cutting: CircuitCuttingConfig | None = None,
    qem: QEMConfig | None = None,
    qec: QECConfig | None = None,
    allow_qpu_link: bool = False,
) -> tuple[list[dict], dict[str, int]]:
    sim = HCUGraphSim(
        graph=graph,
        qa_model=DWaveQAModel(),
        dqc_model=IBMDQCModel(subjob_overhead_s=0.05),
        policy=FIFOPolicy(),
        cfg=SimConfig(seed=3),
        control_runtime=control_runtime,
        compilation=compilation or CompilationConfig(enabled=False),
        cutting=cutting or CircuitCuttingConfig(enabled=False),
        qem=qem or QEMConfig(enabled=False),
        qec=qec or QECConfig(enabled=False),
        allow_qpu_link=allow_qpu_link,
    )
    sim.schedule_job_arrival(job)
    sim.run()
    return sim.job_task_log[job.job_id], dict(job.meta.get("payload_bytes", {}))


def _assert_task_stream_matches(entries: list[dict], native_tasks) -> None:
    assert [entry["stage"] for entry in entries] == [task.stage for task in native_tasks]
    assert [entry["device"] for entry in entries] == [task.device for task in native_tasks]
    for entry, task in zip(entries, native_tasks):
        assert math.isclose(float(entry["duration_s"]), float(task.duration_s), rel_tol=1e-9, abs_tol=1e-12)


def _graph_with_qpu_link() -> HCUCompleteGraph:
    g = make_default_hcu_graph(cpu_num_devices=1, gpu_num_devices=1)
    edges = dict(g.edges)
    edges[("QA", "DQC")] = HCUEdge(src="QA", dst="DQC", latency_s=3.84e-6, bandwidth_Bps=50.0e9)
    edges[("DQC", "QA")] = HCUEdge(src="DQC", dst="QA", latency_s=3.84e-6, bandwidth_Bps=50.0e9)
    return HCUCompleteGraph(nodes=g.nodes, edges=edges)


def test_native_conversion_matches_python_baseline_full_pipeline() -> None:
    graph = make_default_hcu_graph(cpu_num_devices=1, gpu_num_devices=1)
    py_job = JobSpec(job_id=1, pipeline=FULL_PIPELINE)
    entries, payloads = _run_python_job(py_job, graph=graph)

    native_jobs = normalize_jobs(
        [JobSpec(job_id=1, pipeline=FULL_PIPELINE)],
        graph=graph,
        qa_model=DWaveQAModel(),
        dqc_model=IBMDQCModel(subjob_overhead_s=0.05),
        control_runtime=ControlRuntimeModel(),
        policy=FIFOPolicy(),
        sim_seed=3,
    )
    assert len(native_jobs) == 1
    native_tasks = native_jobs[0].tasks
    _assert_task_stream_matches(entries, native_tasks)
    by_stage = {task.stage: task for task in native_tasks}
    assert by_stage["SEND_QA"].payload_bytes == payloads["SEND_QA"]
    assert by_stage["RECV_DQC"].payload_bytes == payloads["RECV_DQC"]


def test_native_conversion_matches_python_with_subroutines() -> None:
    graph = make_default_hcu_graph(cpu_num_devices=1, gpu_num_devices=1)
    compilation = CompilationConfig(enabled=True, compile_device="GPU")
    cutting = CircuitCuttingConfig(
        enabled=True,
        optimizer_device="CPU",
        reconstruction_device="GPU",
        scheduling_mode="multiplier_only",
    )
    qem = QEMConfig(enabled=True, calibration_device="CPU", apply_device="GPU")
    py_job = JobSpec(
        job_id=2,
        pipeline=DQC_ONLY_PIPELINE,
        dqc_depth=1200,
        dqc_num_circuits=16,
        dqc_shots=200,
        dqc_logical_qubits=32,
        param_count=64,
    )
    entries, payloads = _run_python_job(
        py_job,
        graph=graph,
        compilation=compilation,
        cutting=cutting,
        qem=qem,
    )
    native_jobs = normalize_jobs(
        [JobSpec(
            job_id=2,
            pipeline=DQC_ONLY_PIPELINE,
            dqc_depth=1200,
            dqc_num_circuits=16,
            dqc_shots=200,
            dqc_logical_qubits=32,
            param_count=64,
        )],
        graph=graph,
        qa_model=DWaveQAModel(),
        dqc_model=IBMDQCModel(subjob_overhead_s=0.05),
        control_runtime=ControlRuntimeModel(),
        compilation_cfg=compilation,
        cutting_cfg=cutting,
        qem_cfg=qem,
        policy=FIFOPolicy(),
        sim_seed=3,
    )
    native_tasks = native_jobs[0].tasks
    _assert_task_stream_matches(entries, native_tasks)
    by_stage = {task.stage: task for task in native_tasks}
    assert by_stage["COMPILATION_IR_TX"].payload_bytes == payloads["COMPILATION_IR_TX"]
    assert by_stage["CUT_METADATA_TX"].payload_bytes == payloads["CUT_METADATA_TX"]
    assert by_stage["QEM_CALIB_TX"].payload_bytes == payloads["QEM_CALIB_TX"]
    assert by_stage["CUT_RESULT_TX"].payload_bytes == payloads["CUT_RESULT_TX"]


def test_native_conversion_matches_python_for_repeated_dqc_segments() -> None:
    graph = make_default_hcu_graph(cpu_num_devices=1, gpu_num_devices=1)
    compilation = CompilationConfig(enabled=True, compile_device="GPU")
    cutting = CircuitCuttingConfig(
        enabled=True,
        optimizer_device="CPU",
        reconstruction_device="GPU",
        scheduling_mode="multiplier_only",
    )
    qem = QEMConfig(enabled=True, calibration_device="CPU", apply_device="GPU")
    pipeline = (
        "PRE",
        "SEND_DQC",
        "DQC_CTRL_STAGE",
        "DQC",
        "DQC_CTRL_READOUT",
        "RECV_DQC",
        "MID",
        "SEND_DQC",
        "DQC_CTRL_STAGE",
        "DQC",
        "DQC_CTRL_READOUT",
        "RECV_DQC",
        "POST",
    )
    py_job = JobSpec(
        job_id=4,
        pipeline=pipeline,
        dqc_depth=900,
        dqc_num_circuits=8,
        dqc_shots=128,
        dqc_logical_qubits=24,
        param_count=32,
    )
    entries, _ = _run_python_job(
        py_job,
        graph=graph,
        compilation=compilation,
        cutting=cutting,
        qem=qem,
    )
    native_jobs = normalize_jobs(
        [JobSpec(
            job_id=4,
            pipeline=pipeline,
            dqc_depth=900,
            dqc_num_circuits=8,
            dqc_shots=128,
            dqc_logical_qubits=24,
            param_count=32,
        )],
        graph=graph,
        qa_model=DWaveQAModel(),
        dqc_model=IBMDQCModel(subjob_overhead_s=0.05),
        control_runtime=ControlRuntimeModel(),
        compilation_cfg=compilation,
        cutting_cfg=cutting,
        qem_cfg=qem,
        policy=FIFOPolicy(),
        sim_seed=3,
    )
    native_tasks = native_jobs[0].tasks
    _assert_task_stream_matches(entries, native_tasks)


def test_native_conversion_respects_control_variant_qpu_direct() -> None:
    graph = _graph_with_qpu_link()
    control_runtime = ControlRuntimeModel(control_variant="qpu_direct")
    py_job = JobSpec(job_id=3, pipeline=DQC_ONLY_PIPELINE, dqc_num_circuits=8, dqc_shots=64)
    entries, _ = _run_python_job(
        py_job,
        graph=graph,
        control_runtime=control_runtime,
        allow_qpu_link=True,
    )
    native_jobs = normalize_jobs(
        [JobSpec(job_id=3, pipeline=DQC_ONLY_PIPELINE, dqc_num_circuits=8, dqc_shots=64)],
        graph=graph,
        qa_model=DWaveQAModel(),
        dqc_model=IBMDQCModel(subjob_overhead_s=0.05),
        control_runtime=control_runtime,
        policy=FIFOPolicy(),
        sim_seed=3,
    )
    native_tasks = native_jobs[0].tasks
    _assert_task_stream_matches(entries, native_tasks)
    send_task = next(task for task in native_tasks if task.stage == "SEND_DQC")
    assert send_task.meta["route_src"] == "QA"
    assert send_task.meta["route_dst"] == "DQC"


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
        [JobSpec(
            job_id=5,
            pipeline=DQC_ONLY_PIPELINE,
            dqc_depth=1400,
            dqc_num_circuits=12,
            dqc_shots=256,
            dqc_logical_qubits=36,
        )],
        graph=graph,
        qa_model=DWaveQAModel(),
        dqc_model=IBMDQCModel(subjob_overhead_s=0.05),
        control_runtime=ControlRuntimeModel(),
        qec_cfg=qec,
        policy=FIFOPolicy(),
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
        policy=FIFOPolicy(),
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
        sim_cfg=SimConfig(seed=3),
        policy=FIFOPolicy(),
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
            full_stage_executor="explicit",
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
    assert cfg.full_stage_executor == "explicit"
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
