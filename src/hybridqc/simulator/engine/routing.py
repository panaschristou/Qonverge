"""Shared stage routing helpers for HCU simulators."""

from __future__ import annotations

from typing import Callable, Optional, Sequence

from hybridqc.simulator.workloads.spec import Device, JobSpec, Stage

TX_STAGES: tuple[Stage, ...] = (
    "SEND_QA",
    "RECV_QA",
    "SEND_DQC",
    "RECV_DQC",
    "QEC_SYNDROME_TX",
    "QEC_FEEDBACK_TX",
    "COMPILATION_IR_TX",
    "CUT_METADATA_TX",
    "CUT_RESULT_TX",
    "QEM_CALIB_TX",
)

CLASSICAL_STAGES: tuple[Stage, ...] = (
    "PRE",
    "MID",
    "TRANSFORM",
    "POST",
)

STAGE_RESOURCE_BASE: dict[Stage, Device] = {
    "QA": "QA",
    "QA_CTRL_PROGRAM": "QA_CTRL",
    "QA_CTRL_READOUT": "QA_CTRL",
    "DQC": "DQC",
    "DQC_CTRL_STAGE": "DQC_CTRL",
    "DQC_CTRL_READOUT": "DQC_CTRL",
    "QEC_READOUT": "DQC_CTRL",
    "QEC_CTRL_APPLY": "DQC_CTRL",
    "CUT_PREPARE": "DQC_CTRL",
}


def next_non_tx_stage(pipeline: Sequence[Stage], stage: Stage) -> Optional[Stage]:
    try:
        idx = pipeline.index(stage)
    except ValueError as exc:
        raise ValueError(f"Stage '{stage}' not in pipeline") from exc
    for next_stage in pipeline[idx + 1 :]:
        if next_stage not in TX_STAGES:
            return next_stage
    return None


def stage_to_base(
    stage: Stage,
    job: Optional[JobSpec] = None,
    *,
    choose_classical: Optional[Callable[[JobSpec, Stage], Device]] = None,
    decode_device: Device = "GPU",
) -> Optional[Device]:
    if stage in CLASSICAL_STAGES:
        if job is None or choose_classical is None:
            return None
        return choose_classical(job, stage)
    if stage in TX_STAGES:
        return None
    if stage in STAGE_RESOURCE_BASE:
        return STAGE_RESOURCE_BASE[stage]
    if stage == "QEC_DECODE":
        return decode_device
    return None


__all__ = [
    "CLASSICAL_STAGES",
    "STAGE_RESOURCE_BASE",
    "TX_STAGES",
    "next_non_tx_stage",
    "stage_to_base",
]
