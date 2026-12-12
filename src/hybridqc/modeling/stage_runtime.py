"""Neutral stage runtime and device resolution for HybridQC engines."""

from __future__ import annotations

from collections.abc import Callable
from typing import TypeVar

from hybridqc.hcu.runtime_profiles import (
    ClassicalRuntimeModel,
    ControlRuntimeModel,
    DWaveQAModel,
    IBMDQCModel,
    StageRuntimeModel,
)
from hybridqc.modeling.workload import Device, JobSpec, Stage
from hybridqc.subroutines.circuit_cutting import (
    CircuitCuttingConfig,
)
from hybridqc.subroutines.circuit_cutting import (
    payload_bytes as cutting_payload_bytes,
)
from hybridqc.subroutines.circuit_cutting import (
    stage_time_s as cutting_stage_time_s,
)
from hybridqc.subroutines.compilation import (
    CompilationConfig,
)
from hybridqc.subroutines.compilation import (
    payload_bytes as compilation_payload_bytes,
)
from hybridqc.subroutines.compilation import (
    stage_time_s as compilation_stage_time_s,
)
from hybridqc.subroutines.qec import (
    QECConfig,
    qec_decode_time_s,
    qec_feedback_bytes,
    qec_syndrome_bytes,
)
from hybridqc.subroutines.qem import (
    QEMConfig,
)
from hybridqc.subroutines.qem import (
    payload_bytes as qem_payload_bytes,
)
from hybridqc.subroutines.qem import (
    stage_time_s as qem_stage_time_s,
)

_ConfigT = TypeVar("_ConfigT")


def _required_config(config: _ConfigT | None, stage: Stage) -> _ConfigT:
    if config is None:
        raise ValueError(f"{stage} requires its subroutine configuration")
    return config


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
    qec_cfg: QECConfig | None = None,
    compilation_cfg: CompilationConfig | None = None,
    cutting_cfg: CircuitCuttingConfig | None = None,
    qem_cfg: QEMConfig | None = None,
    track_payload: Callable[[JobSpec, str, int], None] | None = None,
    prepare_dqc_exec: Callable[[JobSpec, float], float | None] | None = None,
    prepare_qec_round_exec: Callable[[JobSpec, float], float | None] | None = None,
    adjust_link_time: Callable[[JobSpec, Stage, Device, Device, int, float], float] | None = None,
) -> tuple[Device, float]:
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
        compilation = _required_config(compilation_cfg, stage)
        compile_device = str(compilation.compile_device)
        host = pick_host_node(compile_device)
        return host, compilation_stage_time_s(job, compilation, stage)
    if stage == "COMPILATION_ROUTE":
        compilation = _required_config(compilation_cfg, stage)
        compile_device = str(compilation.compile_device)
        host = pick_host_node(compile_device)
        return host, compilation_stage_time_s(job, compilation, stage)
    if stage == "COMPILATION_IR_TX":
        compilation = _required_config(compilation_cfg, stage)
        compile_device = str(compilation.compile_device)
        host = pick_host_node(compile_device)
        dqc_ctrl = get_ctrl_node(job, "DQC_CTRL")
        payload = compilation_payload_bytes(job, compilation, stage)
        if track_payload is not None:
            track_payload(job, stage, payload)
        return host, transfer_time(stage, host, dqc_ctrl, payload)

    if stage == "CUT_SELECT":
        cutting = _required_config(cutting_cfg, stage)
        optimizer_device = str(cutting.optimizer_device)
        host = pick_host_node(optimizer_device)
        return host, cutting_stage_time_s(job, cutting, stage)
    if stage == "CUT_METADATA_TX":
        cutting = _required_config(cutting_cfg, stage)
        optimizer_device = str(cutting.optimizer_device)
        host = pick_host_node(optimizer_device)
        dqc_ctrl = get_ctrl_node(job, "DQC_CTRL")
        payload = cutting_payload_bytes(job, cutting, stage)
        if track_payload is not None:
            track_payload(job, stage, payload)
        return host, transfer_time(stage, host, dqc_ctrl, payload)
    if stage == "CUT_PREPARE":
        cutting = _required_config(cutting_cfg, stage)
        dqc_ctrl = get_ctrl_node(job, "DQC_CTRL")
        return dqc_ctrl, cutting_stage_time_s(job, cutting, stage)
    if stage == "CUT_RESULT_TX":
        cutting = _required_config(cutting_cfg, stage)
        dqc_ctrl = get_ctrl_node(job, "DQC_CTRL")
        reconstruction_device = str(cutting.reconstruction_device)
        host = pick_host_node(reconstruction_device)
        payload = cutting_payload_bytes(job, cutting, stage)
        if track_payload is not None:
            track_payload(job, stage, payload)
        return host, transfer_time(stage, dqc_ctrl, host, payload)
    if stage == "CUT_RECONSTRUCT":
        cutting = _required_config(cutting_cfg, stage)
        reconstruction_device = str(cutting.reconstruction_device)
        host = pick_host_node(reconstruction_device)
        return host, cutting_stage_time_s(job, cutting, stage)

    if stage == "QEM_CALIBRATE":
        qem = _required_config(qem_cfg, stage)
        calibration_device = str(qem.calibration_device)
        host = pick_host_node(calibration_device)
        return host, qem_stage_time_s(job, qem, stage)
    if stage == "QEM_CALIB_TX":
        qem = _required_config(qem_cfg, stage)
        calibration_device = str(qem.calibration_device)
        host = pick_host_node(calibration_device)
        dqc_ctrl = get_ctrl_node(job, "DQC_CTRL")
        payload = qem_payload_bytes(job, qem, stage)
        if track_payload is not None:
            track_payload(job, stage, payload)
        return host, transfer_time(stage, host, dqc_ctrl, payload)
    if stage == "QEM_APPLY":
        qem = _required_config(qem_cfg, stage)
        apply_device = str(qem.apply_device)
        host = pick_host_node(apply_device)
        payload = qem_payload_bytes(job, qem, stage)
        if track_payload is not None and payload > 0:
            track_payload(job, stage, payload)
        return host, qem_stage_time_s(job, qem, stage)

    decode_device = "GPU" if qec_cfg is None else str(getattr(qec_cfg, "decode_device", "GPU"))
    decode_base = base_node_name(decode_device)

    if stage == "QEC_READOUT":
        qec = _required_config(qec_cfg, stage)
        dqc_ctrl = get_ctrl_node(job, "DQC_CTRL")
        scale = max(0.0, float(qec.controller_scale))
        return dqc_ctrl, control_runtime.qec_ctrl_readout_time_s(qec) * scale
    if stage == "QEC_SYNDROME_TX":
        qec = _required_config(qec_cfg, stage)
        dqc_ctrl = get_ctrl_node(job, "DQC_CTRL")
        syn_bytes = qec_syndrome_bytes(job, qec)
        if track_payload is not None:
            track_payload(job, "QEC_SYNDROME_TX", syn_bytes)
        if decode_base == "DQC_CTRL":
            return dqc_ctrl, 0.0
        host = pick_host_node(decode_device)
        scale = max(0.0, float(qec.transfer_scale))
        return host, transfer_time("QEC_SYNDROME_TX", dqc_ctrl, host, syn_bytes) * scale
    if stage == "QEC_DECODE":
        qec = _required_config(qec_cfg, stage)
        decode_s = qec_decode_time_s(job, qec, control_runtime.qec_decode_time_s(qec))
        if decode_base == "DQC_CTRL":
            dqc_ctrl = get_ctrl_node(job, "DQC_CTRL")
            return dqc_ctrl, decode_s
        host = pick_host_node(decode_device)
        return host, decode_s
    if stage == "QEC_FEEDBACK_TX":
        qec = _required_config(qec_cfg, stage)
        dqc_ctrl = get_ctrl_node(job, "DQC_CTRL")
        fb_bytes = qec_feedback_bytes(job, qec)
        if track_payload is not None:
            track_payload(job, "QEC_FEEDBACK_TX", fb_bytes)
        if decode_base == "DQC_CTRL":
            return dqc_ctrl, 0.0
        host = pick_host_node(decode_device)
        scale = max(0.0, float(qec.transfer_scale))
        return host, transfer_time("QEC_FEEDBACK_TX", host, dqc_ctrl, fb_bytes) * scale
    if stage == "QEC_CTRL_APPLY":
        qec = _required_config(qec_cfg, stage)
        dqc_ctrl = get_ctrl_node(job, "DQC_CTRL")
        scale = max(0.0, float(qec.controller_scale))
        return dqc_ctrl, control_runtime.qec_ctrl_apply_time_s(qec) * scale

    raise ValueError(f"Unknown stage: {stage}")


__all__ = ["resolve_stage_device_and_duration"]
