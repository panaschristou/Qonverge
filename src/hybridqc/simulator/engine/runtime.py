"""Shared stage runtime/device resolution for HCU simulators."""

from __future__ import annotations

from typing import Callable, Optional, Tuple

from hybridqc.hcu.runtime_profiles import (
    ClassicalRuntimeModel,
    ControlRuntimeModel,
    DWaveQAModel,
    IBMDQCModel,
    StageRuntimeModel,
)
from hybridqc.subroutines.compilation import stage_time_s as compilation_stage_time_s, payload_bytes as compilation_payload_bytes
from hybridqc.subroutines.circuit_cutting import stage_time_s as cutting_stage_time_s, payload_bytes as cutting_payload_bytes
from hybridqc.subroutines.qem import stage_time_s as qem_stage_time_s, payload_bytes as qem_payload_bytes
from hybridqc.subroutines.qec import qec_decode_time_s, qec_feedback_bytes, qec_syndrome_bytes
from hybridqc.simulator.workloads.spec import Device, JobSpec, Stage


def _classical_stage_time(
    *,
    job: JobSpec,
    stage: Stage,
    host_model: str,
    base_device: Device,
    stage_model: StageRuntimeModel,
    classical_model: ClassicalRuntimeModel,
) -> float:
    if stage == "PRE":
        t_cpu = job.t_pre_cpu_s
        t_gpu = job.t_pre_gpu_s
    elif stage == "MID":
        t_cpu = job.t_mid_cpu_s
        t_gpu = job.t_mid_gpu_s
    elif stage == "TRANSFORM":
        t_cpu = job.t_transform_cpu_s
        t_gpu = job.t_transform_gpu_s
    elif stage == "POST":
        t_cpu = job.t_post_cpu_s
        t_gpu = job.t_post_gpu_s
    else:
        raise ValueError(f"Unknown classical stage: {stage}")

    use_gpu = base_device == "GPU"
    overhead_s = t_gpu if (use_gpu and t_gpu is not None) else t_cpu
    if host_model == "ops":
        stage_time = stage_model.stage_time_s(
            job, stage, base_device, classical_model, overhead_s=overhead_s
        )
        if stage_time is not None:
            return stage_time
    if use_gpu and t_gpu is not None:
        return t_gpu
    return t_cpu


def _qa_embedding_meta(job: JobSpec) -> tuple[int, float]:
    meta = job.meta or {}
    physical = meta.get("qa_physical_qubits_used", meta.get("physical_qubits_used", 0))
    chain = meta.get("qa_chain_length_mean", meta.get("chain_length_mean", 0.0))
    return int(physical or 0), float(chain or 0.0)


def resolve_stage_device_and_duration(
    *,
    job: JobSpec,
    stage: Stage,
    host_model: str,
    choose_classical: Callable[[JobSpec, Stage], Device],
    pick_host_node: Callable[[Device], Device],
    get_ctrl_node: Callable[[JobSpec, str], Device],
    get_qpu_node: Callable[[JobSpec, str], Device],
    base_node_name: Callable[[Device], str],
    edge_time_s: Callable[[Device, Device, int], float],
    circuit_len_us: Callable[[JobSpec], float],
    classical_model: ClassicalRuntimeModel,
    stage_model: StageRuntimeModel,
    qa_model: DWaveQAModel,
    dqc_model: IBMDQCModel,
    control_runtime: ControlRuntimeModel,
    qec_cfg: Optional[object] = None,
    compilation_cfg: Optional[object] = None,
    cutting_cfg: Optional[object] = None,
    qem_cfg: Optional[object] = None,
    track_payload: Optional[Callable[[JobSpec, str, int], None]] = None,
    prepare_dqc_exec: Optional[Callable[[JobSpec, float], Optional[float]]] = None,
    prepare_qec_round_exec: Optional[Callable[[JobSpec, float], Optional[float]]] = None,
    adjust_link_time: Optional[
        Callable[[JobSpec, Stage, Device, Device, int, float], float]
    ] = None,
) -> Tuple[Device, float]:
    link_mode = control_runtime.control_link_mode()

    def transfer_time(stage_label: Stage, src: Device, dst: Device, payload: int) -> float:
        base_s = edge_time_s(src, dst, payload)
        if adjust_link_time is None:
            return base_s
        return adjust_link_time(job, stage_label, src, dst, payload, base_s)

    if stage in ("PRE", "MID", "TRANSFORM", "POST"):
        chosen = choose_classical(job, stage)
        host = pick_host_node(chosen)
        base = base_node_name(host)
        return host, _classical_stage_time(
            job=job,
            stage=stage,
            host_model=host_model,
            base_device=base,
            stage_model=stage_model,
            classical_model=classical_model,
        )

    if stage == "SEND_QA":
        qa_ctrl = get_ctrl_node(job, "QA_CTRL")
        host = pick_host_node("CPU")
        if track_payload is not None:
            track_payload(job, "SEND_QA", job.qa_in_bytes)
        return host, transfer_time("SEND_QA", host, qa_ctrl, job.qa_in_bytes)
    if stage == "QA_CTRL_PROGRAM":
        qa_ctrl = get_ctrl_node(job, "QA_CTRL")
        return qa_ctrl, control_runtime.qa_ctrl_program_time_s(qa_model)
    if stage == "QA":
        qa_node = get_qpu_node(job, "QA")
        physical_qubits_used, chain_length_mean = _qa_embedding_meta(job)
        return qa_node, qa_model.exec_time_s(
            job.qa_shots,
            physical_qubits_used=physical_qubits_used,
            chain_length_mean=chain_length_mean,
        )
    if stage == "QA_CTRL_READOUT":
        qa_ctrl = get_ctrl_node(job, "QA_CTRL")
        return qa_ctrl, control_runtime.qa_ctrl_readout_time_s(qa_model, job.qa_shots)
    if stage == "RECV_QA":
        qa_ctrl = get_ctrl_node(job, "QA_CTRL")
        host = pick_host_node("CPU")
        qa_out_bytes = control_runtime.qa_result_bytes(job.qa_out_bytes)
        if track_payload is not None:
            track_payload(job, "RECV_QA", qa_out_bytes)
        return host, transfer_time("RECV_QA", qa_ctrl, host, qa_out_bytes)

    if stage == "SEND_DQC":
        dqc_ctrl = get_ctrl_node(job, "DQC_CTRL")
        host = pick_host_node("CPU")
        if track_payload is not None:
            track_payload(job, "SEND_DQC", job.dqc_in_bytes)
        if link_mode == "ctrl_fast":
            qa_ctrl = get_ctrl_node(job, "QA_CTRL")
            return qa_ctrl, transfer_time("SEND_DQC", qa_ctrl, dqc_ctrl, job.dqc_in_bytes)
        if link_mode in ("qpu_direct", "full_bypass"):
            qa_node = get_qpu_node(job, "QA")
            dqc_node = get_qpu_node(job, "DQC")
            return qa_node, transfer_time("SEND_DQC", qa_node, dqc_node, job.dqc_in_bytes)
        return host, transfer_time("SEND_DQC", host, dqc_ctrl, job.dqc_in_bytes)
    if stage == "DQC_CTRL_STAGE":
        dqc_ctrl = get_ctrl_node(job, "DQC_CTRL")
        if link_mode == "full_bypass":
            dqc_node = get_qpu_node(job, "DQC")
            return dqc_node, 0.0
        return dqc_ctrl, control_runtime.dqc_ctrl_stage_time_s(dqc_model)
    if stage == "DQC":
        dqc_node = get_qpu_node(job, "DQC")
        cl_us = circuit_len_us(job)
        per_circuit_us, per_shot_us = (0.0, 0.0)
        if hasattr(dqc_model, "overheads_us"):
            per_circuit_us, per_shot_us = dqc_model.overheads_us(job)
        total_exec = dqc_model.exec_time_s(
            job.dqc_num_circuits,
            job.dqc_shots,
            cl_us,
            per_circuit_overhead_us=per_circuit_us,
            per_shot_overhead_us=per_shot_us,
        )
        if prepare_dqc_exec is not None:
            adjusted_exec = prepare_dqc_exec(job, total_exec)
            if adjusted_exec is not None:
                return dqc_node, adjusted_exec
        if prepare_qec_round_exec is not None:
            qec_exec = prepare_qec_round_exec(job, total_exec)
            if qec_exec is not None:
                return dqc_node, qec_exec
        return dqc_node, total_exec
    if stage == "DQC_CTRL_READOUT":
        dqc_ctrl = get_ctrl_node(job, "DQC_CTRL")
        if link_mode == "full_bypass":
            dqc_node = get_qpu_node(job, "DQC")
            return dqc_node, 0.0
        return dqc_ctrl, control_runtime.dqc_ctrl_readout_time_s()
    if stage == "RECV_DQC":
        dqc_ctrl = get_ctrl_node(job, "DQC_CTRL")
        host = pick_host_node("CPU")
        dqc_out_bytes = control_runtime.dqc_result_bytes(job.dqc_out_bytes)
        if track_payload is not None:
            track_payload(job, "RECV_DQC", dqc_out_bytes)
        if link_mode == "full_bypass":
            return host, 0.0
        return host, transfer_time("RECV_DQC", dqc_ctrl, host, dqc_out_bytes)

    if stage == "COMPILATION_ANALYZE":
        compile_device = "CPU" if compilation_cfg is None else str(getattr(compilation_cfg, "compile_device", "CPU"))
        host = pick_host_node(compile_device)
        return host, compilation_stage_time_s(job, compilation_cfg, stage)
    if stage == "COMPILATION_ROUTE":
        compile_device = "CPU" if compilation_cfg is None else str(getattr(compilation_cfg, "compile_device", "CPU"))
        host = pick_host_node(compile_device)
        return host, compilation_stage_time_s(job, compilation_cfg, stage)
    if stage == "COMPILATION_IR_TX":
        compile_device = "CPU" if compilation_cfg is None else str(getattr(compilation_cfg, "compile_device", "CPU"))
        host = pick_host_node(compile_device)
        dqc_ctrl = get_ctrl_node(job, "DQC_CTRL")
        payload = compilation_payload_bytes(job, compilation_cfg, stage)
        if track_payload is not None:
            track_payload(job, stage, payload)
        return host, transfer_time(stage, host, dqc_ctrl, payload)

    if stage == "CUT_SELECT":
        optimizer_device = "CPU" if cutting_cfg is None else str(getattr(cutting_cfg, "optimizer_device", "CPU"))
        host = pick_host_node(optimizer_device)
        return host, cutting_stage_time_s(job, cutting_cfg, stage)
    if stage == "CUT_METADATA_TX":
        optimizer_device = "CPU" if cutting_cfg is None else str(getattr(cutting_cfg, "optimizer_device", "CPU"))
        host = pick_host_node(optimizer_device)
        dqc_ctrl = get_ctrl_node(job, "DQC_CTRL")
        payload = cutting_payload_bytes(job, cutting_cfg, stage)
        if track_payload is not None:
            track_payload(job, stage, payload)
        return host, transfer_time(stage, host, dqc_ctrl, payload)
    if stage == "CUT_PREPARE":
        dqc_ctrl = get_ctrl_node(job, "DQC_CTRL")
        return dqc_ctrl, cutting_stage_time_s(job, cutting_cfg, stage)
    if stage == "CUT_RESULT_TX":
        dqc_ctrl = get_ctrl_node(job, "DQC_CTRL")
        reconstruction_device = "CPU" if cutting_cfg is None else str(
            getattr(cutting_cfg, "reconstruction_device", "CPU")
        )
        host = pick_host_node(reconstruction_device)
        payload = cutting_payload_bytes(job, cutting_cfg, stage)
        if track_payload is not None:
            track_payload(job, stage, payload)
        return host, transfer_time(stage, dqc_ctrl, host, payload)
    if stage == "CUT_RECONSTRUCT":
        reconstruction_device = "CPU" if cutting_cfg is None else str(
            getattr(cutting_cfg, "reconstruction_device", "CPU")
        )
        host = pick_host_node(reconstruction_device)
        return host, cutting_stage_time_s(job, cutting_cfg, stage)

    if stage == "QEM_CALIBRATE":
        calibration_device = "CPU" if qem_cfg is None else str(getattr(qem_cfg, "calibration_device", "CPU"))
        host = pick_host_node(calibration_device)
        return host, qem_stage_time_s(job, qem_cfg, stage)
    if stage == "QEM_CALIB_TX":
        calibration_device = "CPU" if qem_cfg is None else str(getattr(qem_cfg, "calibration_device", "CPU"))
        host = pick_host_node(calibration_device)
        dqc_ctrl = get_ctrl_node(job, "DQC_CTRL")
        payload = qem_payload_bytes(job, qem_cfg, stage)
        if track_payload is not None:
            track_payload(job, stage, payload)
        return host, transfer_time(stage, host, dqc_ctrl, payload)
    if stage == "QEM_APPLY":
        apply_device = "CPU" if qem_cfg is None else str(getattr(qem_cfg, "apply_device", "CPU"))
        host = pick_host_node(apply_device)
        payload = qem_payload_bytes(job, qem_cfg, stage)
        if track_payload is not None and payload > 0:
            track_payload(job, stage, payload)
        return host, qem_stage_time_s(job, qem_cfg, stage)

    decode_device = "GPU" if qec_cfg is None else str(getattr(qec_cfg, "decode_device", "GPU"))
    decode_base = base_node_name(decode_device)

    if stage == "QEC_READOUT":
        dqc_ctrl = get_ctrl_node(job, "DQC_CTRL")
        scale = 1.0 if qec_cfg is None else max(0.0, float(getattr(qec_cfg, "controller_scale", 1.0)))
        return dqc_ctrl, control_runtime.qec_ctrl_readout_time_s(qec_cfg) * scale
    if stage == "QEC_SYNDROME_TX":
        dqc_ctrl = get_ctrl_node(job, "DQC_CTRL")
        syn_bytes = 0 if qec_cfg is None else qec_syndrome_bytes(job, qec_cfg)
        if track_payload is not None:
            track_payload(job, "QEC_SYNDROME_TX", syn_bytes)
        if decode_base == "DQC_CTRL":
            return dqc_ctrl, 0.0
        host = pick_host_node(decode_device)
        scale = 1.0 if qec_cfg is None else max(0.0, float(getattr(qec_cfg, "transfer_scale", 1.0)))
        return host, transfer_time("QEC_SYNDROME_TX", dqc_ctrl, host, syn_bytes) * scale
    if stage == "QEC_DECODE":
        decode_s = qec_decode_time_s(job, qec_cfg, control_runtime.qec_decode_time_s(qec_cfg))
        if decode_base == "DQC_CTRL":
            dqc_ctrl = get_ctrl_node(job, "DQC_CTRL")
            return dqc_ctrl, decode_s
        host = pick_host_node(decode_device)
        return host, decode_s
    if stage == "QEC_FEEDBACK_TX":
        dqc_ctrl = get_ctrl_node(job, "DQC_CTRL")
        fb_bytes = 0 if qec_cfg is None else qec_feedback_bytes(job, qec_cfg)
        if track_payload is not None:
            track_payload(job, "QEC_FEEDBACK_TX", fb_bytes)
        if decode_base == "DQC_CTRL":
            return dqc_ctrl, 0.0
        host = pick_host_node(decode_device)
        scale = 1.0 if qec_cfg is None else max(0.0, float(getattr(qec_cfg, "transfer_scale", 1.0)))
        return host, transfer_time("QEC_FEEDBACK_TX", host, dqc_ctrl, fb_bytes) * scale
    if stage == "QEC_CTRL_APPLY":
        dqc_ctrl = get_ctrl_node(job, "DQC_CTRL")
        scale = 1.0 if qec_cfg is None else max(0.0, float(getattr(qec_cfg, "controller_scale", 1.0)))
        return dqc_ctrl, control_runtime.qec_ctrl_apply_time_s(qec_cfg) * scale

    raise ValueError(f"Unknown stage: {stage}")


__all__ = ["resolve_stage_device_and_duration"]
