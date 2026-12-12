from __future__ import annotations

import copy

from hybridqc.simulator.engine import (
    FIFOPolicy,
    HCUGraphSim,
    HCUGraphSimStep,
    SimConfig,
    StepConfig,
    Task,
    summarize_report,
)
from hybridqc.subroutines.compilation import CompilationConfig
from hybridqc.subroutines.circuit_cutting import CircuitCuttingConfig
from hybridqc.subroutines.compilation import payload_bytes as compilation_payload_bytes
from hybridqc.subroutines.circuit_cutting import payload_bytes as cutting_payload_bytes
from hybridqc.hcu.runtime_profiles import DWaveQAModel, IBMDQCModel
from hybridqc.subroutines.qec import QECConfig, QEC_STAGES
from hybridqc.subroutines.qem import QEMConfig
from hybridqc.subroutines.qem import payload_bytes as qem_payload_bytes
from hybridqc.hcu.topology import make_default_hcu_graph
from hybridqc.simulator.workloads.spec import JobSpec
from hybridqc.simulator.workloads.profiles import DQC_ONLY_PIPELINE


def _make_job(job_id: int = 1) -> JobSpec:
    return JobSpec(
        job_id=job_id,
        arrive_time_s=0.0,
        workload="test",
        pipeline=DQC_ONLY_PIPELINE,
        dqc_depth=1200,
        dqc_num_circuits=16,
        dqc_shots=200,
        dqc_logical_qubits=32,
        param_count=96,
    )


def _make_sim(
    *,
    qec: QECConfig | None = None,
    compilation: CompilationConfig | None = None,
    cutting: CircuitCuttingConfig | None = None,
    qem: QEMConfig | None = None,
) -> HCUGraphSim:
    return HCUGraphSim(
        graph=make_default_hcu_graph(cpu_num_devices=1, gpu_num_devices=1),
        qa_model=DWaveQAModel(),
        dqc_model=IBMDQCModel(subjob_overhead_s=0.05),
        policy=FIFOPolicy(),
        cfg=SimConfig(seed=3),
        qec=qec or QECConfig(enabled=False),
        compilation=compilation or CompilationConfig(enabled=False),
        cutting=cutting or CircuitCuttingConfig(enabled=False),
        qem=qem or QEMConfig(enabled=False),
    )


def _job_stage_list(sim: HCUGraphSim, job_id: int) -> list[str]:
    entries = sim.job_task_log[job_id]
    return [str(e["stage"]) for e in sorted(entries, key=lambda e: float(e["start_s"]))]


def _contains_subsequence(seq: list[str], subseq: list[str]) -> bool:
    it = iter(seq)
    return all(any(x == token for x in it) for token in subseq)


def test_dynamic_next_node_predicts_hooks_correctly() -> None:
    sim = _make_sim(
        compilation=CompilationConfig(enabled=True, compile_device="CPU"),
        cutting=CircuitCuttingConfig(enabled=True, optimizer_device="CPU", reconstruction_device="GPU"),
        qem=QEMConfig(enabled=True, calibration_device="CPU", apply_device="GPU"),
    )
    job = _make_job()
    sim.schedule_job_arrival(job)

    t_transform = Task(
        job=job,
        stage="TRANSFORM",
        device="CPU",
        duration_s=0.0,
        enqueued_at=0.0,
        pipeline_idx=1,
    )
    assert sim.stage_next_node(t_transform) == "CPU"

    t_recv = Task(
        job=job,
        stage="RECV_DQC",
        device="CPU",
        duration_s=0.0,
        enqueued_at=0.0,
        pipeline_idx=6,
    )
    assert sim.stage_next_node(t_recv) == "GPU"

    t_qem = Task(
        job=job,
        stage="QEM_APPLY",
        device="GPU",
        duration_s=0.0,
        enqueued_at=0.0,
        pipeline_idx=6,
    )
    assert sim.stage_next_node(t_qem) == "GPU"


def test_dynamic_next_node_predicts_qec_apply_transitions() -> None:
    sim = _make_sim(qec=QECConfig(enabled=True, mode="blocking", rounds=2, decoder="mwpm"))
    job = _make_job(job_id=2)
    job.meta["qec_wait_round"] = True
    job.meta["qec_wait_final"] = False
    job.meta["qec_pending"] = 1

    t_apply = Task(
        job=job,
        stage="QEC_CTRL_APPLY",
        device="DQC_CTRL",
        duration_s=0.0,
        enqueued_at=0.0,
        pipeline_idx=5,
    )
    assert sim.stage_next_node(t_apply) == "DQC"


def test_stage_sequence_pre_and_post_subroutines() -> None:
    sim = _make_sim(
        compilation=CompilationConfig(enabled=True),
        cutting=CircuitCuttingConfig(enabled=True),
        qem=QEMConfig(enabled=True),
    )
    job = _make_job()
    sim.schedule_job_arrival(job)
    sim.run()

    stages = _job_stage_list(sim, job.job_id)
    expected = [
        "PRE",
        "TRANSFORM",
        "COMPILATION_ANALYZE",
        "COMPILATION_ROUTE",
        "COMPILATION_IR_TX",
        "CUT_SELECT",
        "CUT_METADATA_TX",
        "CUT_PREPARE",
        "QEM_CALIBRATE",
        "QEM_CALIB_TX",
        "SEND_DQC",
        "DQC_CTRL_STAGE",
        "DQC",
        "DQC_CTRL_READOUT",
        "RECV_DQC",
        "QEM_APPLY",
        "CUT_RESULT_TX",
        "CUT_RECONSTRUCT",
        "POST",
    ]
    assert _contains_subsequence(stages, expected)


def test_qec_stage_sequence_all_decoders() -> None:
    for decoder in ("mwpm", "union_find", "belief_propagation", "neural_rnn", "neural_gnn"):
        sim = _make_sim(
            qec=QECConfig(
                enabled=True,
                mode="blocking",
                rounds=2,
                decoder=decoder,
                decode_device="GPU",
            )
        )
        job = _make_job()
        sim.schedule_job_arrival(job)
        sim.run()

        stages = _job_stage_list(sim, job.job_id)
        for st in QEC_STAGES:
            assert st in stages
        assert stages.count("QEC_READOUT") == 2
        assert stages.count("QEC_CTRL_APPLY") == 2
        assert stages.count("DQC") == 2


def test_runtime_meta_reset_allows_job_reuse() -> None:
    job = _make_job(job_id=7)
    cfg = QECConfig(enabled=True, rounds=3, mode="blocking", decoder="mwpm")

    sim1 = _make_sim(qec=cfg)
    sim1.schedule_job_arrival(job)
    sim1.run()
    meta1 = copy.deepcopy(job.meta)
    assert meta1["qec_rounds_done"] == 3

    sim2 = _make_sim(qec=cfg)
    sim2.schedule_job_arrival(job)
    sim2.run()
    meta2 = copy.deepcopy(job.meta)
    assert meta2["qec_rounds_done"] == 3
    assert meta2["qec_total_rounds"] == 3


def test_summary_includes_subroutine_metrics() -> None:
    sim = _make_sim(
        compilation=CompilationConfig(enabled=True),
        cutting=CircuitCuttingConfig(enabled=True),
        qem=QEMConfig(enabled=True),
    )
    job = _make_job()
    sim.schedule_job_arrival(job)
    sim.run()
    summary = summarize_report(sim.report())

    for key in (
        "qec_service_s",
        "qec_wait_s",
        "compilation_service_s",
        "compilation_wait_s",
        "cutting_service_s",
        "cutting_wait_s",
        "qem_service_s",
        "qem_wait_s",
    ):
        assert key in summary
    assert any(k in summary for k in ("compilation_tasks_n", "cutting_tasks_n", "qem_tasks_n"))


def test_step_sim_accepts_subroutine_configs() -> None:
    step = HCUGraphSimStep(
        graph=make_default_hcu_graph(cpu_num_devices=1, gpu_num_devices=1),
        qa_model=DWaveQAModel(),
        dqc_model=IBMDQCModel(subjob_overhead_s=0.05),
        policy=FIFOPolicy(),
        cfg=StepConfig(dt_s=0.01, horizon_s=1.0, seed=1),
        qec=QECConfig(enabled=False),
        compilation=CompilationConfig(enabled=True, variant="latency_optimized"),
        cutting=CircuitCuttingConfig(enabled=True, variant="wire_cutting_qpd"),
        qem=QEMConfig(enabled=True, variant="readout_mitigation"),
    )
    job = _make_job(job_id=19)
    step.schedule_job_arrival(job)
    step.run()
    rep = step.report()
    assert "total_time_s" in rep


def test_subroutine_transfer_payloads_scale_with_problem_structure() -> None:
    small = JobSpec(
        job_id=31,
        pipeline=DQC_ONLY_PIPELINE,
        dqc_in_bytes=64_000,
        dqc_out_bytes=24_000,
        dqc_depth=400,
        dqc_num_circuits=8,
        dqc_shots=128,
        dqc_logical_qubits=16,
        param_count=24,
        gate_count_1q=600,
        gate_count_2q=120,
    )
    large = JobSpec(
        job_id=32,
        pipeline=DQC_ONLY_PIPELINE,
        dqc_in_bytes=512_000,
        dqc_out_bytes=192_000,
        dqc_depth=2200,
        dqc_num_circuits=48,
        dqc_shots=2048,
        dqc_logical_qubits=72,
        param_count=180,
        gate_count_1q=18_000,
        gate_count_2q=4_500,
    )

    compilation = CompilationConfig(enabled=True, variant="noise_aware")
    assert compilation_payload_bytes(large, compilation, "COMPILATION_IR_TX") > compilation_payload_bytes(
        small, compilation, "COMPILATION_IR_TX"
    )

    qem_small = QEMConfig(enabled=True, variant="readout_mitigation")
    qem_large = QEMConfig(enabled=True, variant="pec", pec_gamma=3.5)
    assert qem_payload_bytes(large, qem_large, "QEM_CALIB_TX") > qem_payload_bytes(
        small, qem_small, "QEM_CALIB_TX"
    )
    assert qem_payload_bytes(large, qem_large, "QEM_APPLY") > qem_payload_bytes(
        small, qem_small, "QEM_APPLY"
    )

    cutting_small = CircuitCuttingConfig(enabled=True, variant="wire_cutting_qpd", wire_cuts=1, num_samples=512)
    cutting_large = CircuitCuttingConfig(
        enabled=True,
        variant="dynamic_cut_selection",
        max_subcircuit_qubits=20,
        max_subcircuit_depth=300,
        num_samples=4096,
        max_scheduler_fragments=12,
    )
    sim_small = _make_sim(cutting=cutting_small)
    sim_large = _make_sim(cutting=cutting_large)
    sim_small.schedule_job_arrival(small)
    sim_large.schedule_job_arrival(large)
    assert cutting_payload_bytes(small, cutting_small, "CUT_METADATA_TX") < cutting_payload_bytes(
        large, cutting_large, "CUT_METADATA_TX"
    )
    assert cutting_payload_bytes(small, cutting_small, "CUT_RESULT_TX") < cutting_payload_bytes(
        large, cutting_large, "CUT_RESULT_TX"
    )
