from __future__ import annotations

import pytest

from hybridqc.hcu.runtime_profiles import ControlRuntimeModel, DWaveQAModel, IBMDQCModel
from hybridqc.hcu.topology import make_default_hcu_graph
from hybridqc.simulator.engine import FIFOPolicy, SimConfig, run_policy_once
from hybridqc.simulator.workloads.profiles import DQC_ONLY_PIPELINE, FULL_PIPELINE
from hybridqc.simulator.workloads.spec import JobSpec
from hybridqc.subroutines.circuit_cutting import CircuitCuttingConfig
from hybridqc.subroutines.compilation import CompilationConfig
from hybridqc.subroutines.qec import QECConfig
from hybridqc.subroutines.qem import QEMConfig


def _run_golden(jobs: list[JobSpec], **kwargs) -> dict:
    return run_policy_once(
        graph=make_default_hcu_graph(cpu_num_devices=2, gpu_num_devices=1),
        qa_model=DWaveQAModel(),
        dqc_model=IBMDQCModel(subjob_overhead_s=0.05),
        sim_cfg=SimConfig(seed=11),
        jobs=jobs,
        policy=FIFOPolicy(),
        static_load=True,
        control_runtime=ControlRuntimeModel(),
        **kwargs,
    )


def test_golden_dqc_only_single_job_summary_is_stable() -> None:
    summary = _run_golden(
        [
            JobSpec(
                job_id=1,
                pipeline=DQC_ONLY_PIPELINE,
                dqc_depth=1000,
                dqc_num_circuits=8,
                dqc_shots=128,
                dqc_logical_qubits=24,
            )
        ],
        qec=QECConfig(enabled=False),
        compilation=CompilationConfig(enabled=False),
        cutting=CircuitCuttingConfig(enabled=False),
        qem=QEMConfig(enabled=False),
    )

    assert summary["total_time_s"] == pytest.approx(0.44340817152)
    assert summary["makespan_mean_s"] == pytest.approx(0.44340817152)
    assert summary["stage_service_time"]["DQC"] == pytest.approx(0.3584)
    assert summary["stage_service_time"]["DQC_CTRL_STAGE"] == pytest.approx(0.05)


def test_golden_full_pipeline_with_subroutines_summary_is_stable() -> None:
    summary = _run_golden(
        [
            JobSpec(
                job_id=1,
                pipeline=FULL_PIPELINE,
                dqc_depth=1200,
                dqc_num_circuits=12,
                dqc_shots=160,
                dqc_logical_qubits=32,
                qa_shots=50,
                param_count=48,
            )
        ],
        qec=QECConfig(
            enabled=True,
            model="full_stage",
            decoder="union_find",
            code_family="surface_rotated",
            code_distance=5,
            rounds=8,
        ),
        compilation=CompilationConfig(enabled=True, compile_device="GPU", cache_enabled=False),
        cutting=CircuitCuttingConfig(enabled=True, scheduling_mode="multiplier_only"),
        qem=QEMConfig(enabled=True, variant="zne", zne_scale_factors=(1.0, 1.5, 2.0)),
    )

    assert summary["total_time_s"] == pytest.approx(2.46073581692)
    assert summary["makespan_mean_s"] == pytest.approx(2.46073581692)
    assert summary["stage_service_time"]["COMPILATION_ROUTE"] == pytest.approx(0.12)
    assert summary["stage_service_time"]["DQC"] == pytest.approx(2.16)
    assert summary["stage_service_time"]["QEC_SYNDROME_TX"] == pytest.approx(3.073536e-05)
