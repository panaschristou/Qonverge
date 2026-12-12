from __future__ import annotations

import pytest

from hybridqc.simulator.engine import FIFOPolicy, HCUGraphSim, SimConfig
from hybridqc.hcu.links import HCUEdge
from hybridqc.hcu.runtime_profiles import ControlRuntimeModel, DWaveQAModel, IBMDQCModel
from hybridqc.hcu.topology import HCUCompleteGraph, make_default_hcu_graph
from hybridqc.simulator.workloads.spec import JobSpec
from hybridqc.simulator.workloads.profiles import DQC_ONLY_PIPELINE


def _make_job(job_id: int = 1) -> JobSpec:
    return JobSpec(
        job_id=job_id,
        arrive_time_s=0.0,
        workload="control_test",
        pipeline=DQC_ONLY_PIPELINE,
        dqc_num_circuits=8,
        dqc_shots=64,
        dqc_out_bytes=4096,
    )


def _graph_with_qpu_link() -> HCUCompleteGraph:
    g = make_default_hcu_graph(cpu_num_devices=1, gpu_num_devices=1)
    edges = dict(g.edges)
    edges[("QA_CTRL", "DQC_CTRL")] = HCUEdge(src="QA_CTRL", dst="DQC_CTRL", latency_s=3.84e-6, bandwidth_Bps=50.0e9)
    edges[("DQC_CTRL", "QA_CTRL")] = HCUEdge(src="DQC_CTRL", dst="QA_CTRL", latency_s=3.84e-6, bandwidth_Bps=50.0e9)
    edges[("QA", "DQC")] = HCUEdge(src="QA", dst="DQC", latency_s=3.84e-6, bandwidth_Bps=50.0e9)
    edges[("DQC", "QA")] = HCUEdge(src="DQC", dst="QA", latency_s=3.84e-6, bandwidth_Bps=50.0e9)
    return HCUCompleteGraph(nodes=g.nodes, edges=edges)


def _graph_with_ctrl_link() -> HCUCompleteGraph:
    g = make_default_hcu_graph(cpu_num_devices=1, gpu_num_devices=1)
    edges = dict(g.edges)
    edges[("QA_CTRL", "DQC_CTRL")] = HCUEdge(src="QA_CTRL", dst="DQC_CTRL", latency_s=3.84e-6, bandwidth_Bps=50.0e9)
    edges[("DQC_CTRL", "QA_CTRL")] = HCUEdge(src="DQC_CTRL", dst="QA_CTRL", latency_s=3.84e-6, bandwidth_Bps=50.0e9)
    return HCUCompleteGraph(nodes=g.nodes, edges=edges)


def _make_sim(
    *,
    graph: HCUCompleteGraph,
    control_runtime: ControlRuntimeModel,
    allow_qpu_link: bool,
) -> HCUGraphSim:
    return HCUGraphSim(
        graph=graph,
        qa_model=DWaveQAModel(),
        dqc_model=IBMDQCModel(subjob_overhead_s=0.05),
        policy=FIFOPolicy(),
        cfg=SimConfig(seed=5),
        control_runtime=control_runtime,
        allow_qpu_link=allow_qpu_link,
    )


def test_control_variant_ctrl_to_ctrl_send_path() -> None:
    sim = _make_sim(
        graph=_graph_with_ctrl_link(),
        control_runtime=ControlRuntimeModel(control_variant="ctrl_to_ctrl"),
        allow_qpu_link=False,
    )
    job = _make_job()
    dev, _ = sim._stage_device_and_duration(job, "SEND_DQC")
    assert dev == "QA_CTRL"


def test_control_variant_controller_processing_adds_postprocess_latency() -> None:
    sim = _make_sim(
        graph=make_default_hcu_graph(cpu_num_devices=1, gpu_num_devices=1),
        control_runtime=ControlRuntimeModel(control_variant="controller_processing", dqc_ctrl_readout_s=0.0),
        allow_qpu_link=False,
    )
    job = _make_job()
    _, dqc_ctrl_readout = sim._stage_device_and_duration(job, "DQC_CTRL_READOUT")
    assert dqc_ctrl_readout >= 0.6e-6


def test_control_variant_cryo_edge_controller_runtime_adjustments() -> None:
    dqc_model = IBMDQCModel(subjob_overhead_s=0.05)
    cryo = ControlRuntimeModel(control_variant="cryo_edge_controller", dqc_ctrl_readout_s=2.0e-6)
    baseline = ControlRuntimeModel(control_variant="host_relay", dqc_ctrl_readout_s=2.0e-6)
    assert abs(cryo.dqc_ctrl_stage_time_s(dqc_model) - (baseline.dqc_ctrl_stage_time_s(dqc_model) - 0.2e-6)) < 1e-12
    assert abs(cryo.dqc_ctrl_readout_time_s() - 2.3e-6) < 1e-12


def test_control_variant_payload_scaling_applies_to_recv_dqc() -> None:
    sim = _make_sim(
        graph=make_default_hcu_graph(cpu_num_devices=1, gpu_num_devices=1),
        control_runtime=ControlRuntimeModel(control_variant="host_relay", dqc_result_payload_scale=0.5),
        allow_qpu_link=False,
    )
    job = _make_job()
    sim._stage_device_and_duration(job, "RECV_DQC")
    assert job.meta["payload_bytes"]["RECV_DQC"] == 2048


def test_control_variant_qpu_direct_routes_send_via_qa() -> None:
    sim = _make_sim(
        graph=_graph_with_qpu_link(),
        control_runtime=ControlRuntimeModel(control_variant="qpu_direct"),
        allow_qpu_link=True,
    )
    job = _make_job()
    dev_send, _ = sim._stage_device_and_duration(job, "SEND_DQC")
    dev_ctrl, ctrl_s = sim._stage_device_and_duration(job, "DQC_CTRL_STAGE")
    assert dev_send == "QA"
    assert dev_ctrl == "DQC_CTRL"
    assert ctrl_s > 0.0


def test_control_variant_full_bypass_skips_dqc_ctrl_stages() -> None:
    sim = _make_sim(
        graph=_graph_with_qpu_link(),
        control_runtime=ControlRuntimeModel(control_variant="full_bypass"),
        allow_qpu_link=True,
    )
    job = _make_job()
    dev_send, _ = sim._stage_device_and_duration(job, "SEND_DQC")
    dev_ctrl_stage, ctrl_stage_s = sim._stage_device_and_duration(job, "DQC_CTRL_STAGE")
    dev_ctrl_readout, ctrl_readout_s = sim._stage_device_and_duration(job, "DQC_CTRL_READOUT")
    _, recv_s = sim._stage_device_and_duration(job, "RECV_DQC")
    assert dev_send == "QA"
    assert dev_ctrl_stage == "DQC"
    assert ctrl_stage_s == 0.0
    assert dev_ctrl_readout == "DQC"
    assert ctrl_readout_s == 0.0
    assert recv_s == 0.0


def test_control_variant_hierarchical_controller_mesh_requires_ctrl_link() -> None:
    job = _make_job()
    sim = _make_sim(
        graph=_graph_with_ctrl_link(),
        control_runtime=ControlRuntimeModel(control_variant="hierarchical_controller_mesh"),
        allow_qpu_link=False,
    )
    send_dev, _ = sim._stage_device_and_duration(job, "SEND_DQC")
    _, dqc_ctrl_stage = sim._stage_device_and_duration(job, "DQC_CTRL_STAGE")
    _, dqc_ctrl_readout = sim._stage_device_and_duration(job, "DQC_CTRL_READOUT")
    assert send_dev == "QA_CTRL"
    assert dqc_ctrl_stage >= 0.05 + 1.2e-6
    assert dqc_ctrl_readout >= 1.3e-6


def test_control_variant_hierarchical_controller_mesh_missing_edge_fails() -> None:
    with pytest.raises(ValueError, match="requires QA_CTRL->DQC_CTRL edge"):
        _make_sim(
            graph=make_default_hcu_graph(cpu_num_devices=1, gpu_num_devices=1),
            control_runtime=ControlRuntimeModel(control_variant="hierarchical_controller_mesh"),
            allow_qpu_link=False,
        )
