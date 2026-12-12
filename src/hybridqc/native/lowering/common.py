"""Shared runtime resolution and DQC interval lowering helpers."""

from __future__ import annotations

from typing import Any

from hybridqc.hcu.runtime_profiles import (
    ClassicalRuntimeModel,
    ControlRuntimeModel,
    DWaveQAModel,
    IBMDQCModel,
    StageRuntimeModel,
)
from hybridqc.hcu.topology import HCUCompleteGraph
from hybridqc.modeling.stage_runtime import resolve_stage_device_and_duration
from hybridqc.modeling.workload import DQCPubSpec, JobSpec
from hybridqc.subroutines.circuit_cutting import (
    CircuitCuttingConfig,
)
from hybridqc.subroutines.circuit_cutting import (
    exec_multiplier as cutting_exec_multiplier,
)
from hybridqc.subroutines.circuit_cutting import (
    fragment_qubits as cutting_fragment_qubits,
)
from hybridqc.subroutines.compilation import CompilationConfig
from hybridqc.subroutines.qec import QECConfig
from hybridqc.subroutines.qem import QEMConfig
from hybridqc.subroutines.qem import exec_multiplier as qem_exec_multiplier

from ..schema.ids import base_node_name
from .replicas import ReplicaChooser, pick_node


def _base_node_name(name: str) -> str:
    return base_node_name(name)


def _pick_node(graph: HCUCompleteGraph, base: str) -> str:
    return pick_node(graph, base)


def _pick_host_for_stage(job: JobSpec, stage: str, graph: HCUCompleteGraph) -> str:
    requested = None
    if job.classical_devices:
        requested = job.classical_devices.get(stage)
    base = str(requested or "CPU")
    return _pick_node(graph, base)


def _runtime_bind_base(base: str) -> str:
    return _base_node_name(str(base))


def _track_payload(job: JobSpec, label: str, bytes_payload: int) -> None:
    payloads = job.meta.setdefault("payload_bytes", {})
    payloads[str(label)] = int(bytes_payload)


def _task_requirements(
    job: JobSpec,
    stage: str,
    device: str,
    cutting_cfg: CircuitCuttingConfig | None,
) -> tuple[float, int]:
    base = _base_node_name(device)
    if stage in ("PRE", "MID", "TRANSFORM", "POST"):
        return float(job.classical_mem_gb), 0
    if stage.startswith("COMPILATION_") or stage.startswith("CUT_") or stage.startswith("QEM_"):
        if base in ("CPU", "GPU"):
            return float(job.classical_mem_gb), 0
        return 0.0, 0
    if stage == "QEC_DECODE" and base in ("CPU", "GPU"):
        return float(job.classical_mem_gb), 0
    if stage == "QA":
        return 0.0, int(job.qa_logical_qubits)
    if stage == "DQC":
        if (
            cutting_cfg is not None
            and cutting_cfg.enabled
            and str(cutting_cfg.scheduling_mode).strip().lower() == "fragmented"
        ):
            return 0.0, int(cutting_fragment_qubits(job, cutting_cfg))
        return 0.0, int(job.dqc_logical_qubits)
    return 0.0, 0


def _dqc_exec_multiplier(
    job: JobSpec, qem_cfg: QEMConfig | None, cutting_cfg: CircuitCuttingConfig | None
) -> float:
    mult = 1.0
    if qem_cfg is not None and qem_cfg.enabled:
        mult *= float(qem_exec_multiplier(qem_cfg))
    if cutting_cfg is not None and cutting_cfg.enabled:
        mult *= float(cutting_exec_multiplier(job, cutting_cfg))
    return max(1.0, mult)


def _resolve_stage(
    *,
    job: JobSpec,
    stage: str,
    graph: HCUCompleteGraph,
    qa_model: DWaveQAModel,
    dqc_model: IBMDQCModel,
    control_runtime: ControlRuntimeModel,
    compilation_cfg: CompilationConfig | None,
    qem_cfg: QEMConfig | None,
    cutting_cfg: CircuitCuttingConfig | None,
    qec_cfg: QECConfig | None,
    classical_model: ClassicalRuntimeModel,
    stage_model: StageRuntimeModel,
    host_model: str,
    replica_chooser: ReplicaChooser | None = None,
) -> tuple[str, float]:
    def choose_classical(j: JobSpec, st: str) -> str:
        if j.classical_devices and st in j.classical_devices:
            return str(j.classical_devices[st])
        return "CPU"

    def pick_node(base: str) -> str:
        if replica_chooser is not None:
            return replica_chooser.pick(job, str(base))
        return _pick_node(graph, str(base))

    return resolve_stage_device_and_duration(
        job=job,
        stage=stage,
        host_model=host_model,
        choose_classical=choose_classical,
        pick_host_node=pick_node,
        get_ctrl_node=lambda j, base: pick_node(str(base)),
        get_qpu_node=lambda j, base: pick_node(str(base)),
        base_node_name=_base_node_name,
        edge_time_s=graph.edge_time_s,
        circuit_len_us=lambda j: _job_circuit_len_us(j, dqc_model),
        classical_model=classical_model,
        stage_model=stage_model,
        qa_model=qa_model,
        dqc_model=dqc_model,
        control_runtime=control_runtime,
        qec_cfg=qec_cfg,
        compilation_cfg=compilation_cfg,
        cutting_cfg=cutting_cfg,
        qem_cfg=qem_cfg,
        track_payload=_track_payload,
        prepare_dqc_exec=None,
        prepare_qec_round_exec=None,
    )


def _route_meta_for_stage(
    *,
    job: JobSpec,
    stage: str,
    device: str,
    graph: HCUCompleteGraph,
    control_runtime: ControlRuntimeModel,
    compilation_cfg: CompilationConfig | None,
    qem_cfg: QEMConfig | None,
    cutting_cfg: CircuitCuttingConfig | None,
) -> dict[str, Any] | None:
    link_mode = control_runtime.control_link_mode()

    def bound(base: str) -> str:
        key = {
            "QA": "qa_node",
            "DQC": "dqc_node",
            "QA_CTRL": "qa_ctrl_node",
            "DQC_CTRL": "dqc_ctrl_node",
        }.get(base)
        if key is None:
            return base
        return str(job.meta.get(key, base))

    if stage == "SEND_QA":
        return _tx_meta(device, bound("QA_CTRL"))
    if stage == "RECV_QA":
        return _tx_meta(bound("QA_CTRL"), device)
    if stage == "SEND_DQC":
        if link_mode == "ctrl_fast":
            return _tx_meta(bound("QA_CTRL"), bound("DQC_CTRL"))
        if link_mode in ("qpu_direct", "full_bypass"):
            return _tx_meta(bound("QA"), bound("DQC"))
        return _tx_meta(device, bound("DQC_CTRL"))
    if stage == "RECV_DQC":
        if link_mode == "full_bypass":
            return None
        return _tx_meta(bound("DQC_CTRL"), device)
    if stage == "COMPILATION_IR_TX":
        src = _runtime_bind_base(getattr(compilation_cfg, "compile_device", "CPU"))
        return _tx_meta(src, bound("DQC_CTRL"))
    if stage == "CUT_METADATA_TX":
        src = _runtime_bind_base(getattr(cutting_cfg, "optimizer_device", "CPU"))
        return _tx_meta(src, bound("DQC_CTRL"))
    if stage == "CUT_RESULT_TX":
        dst = _runtime_bind_base(getattr(cutting_cfg, "reconstruction_device", "CPU"))
        return _tx_meta(bound("DQC_CTRL"), dst)
    if stage == "QEM_CALIB_TX":
        src = _runtime_bind_base(getattr(qem_cfg, "calibration_device", "CPU"))
        return _tx_meta(src, bound("DQC_CTRL"))
    return None


def _job_circuit_len_us(job: JobSpec, dqc_model: IBMDQCModel) -> float:
    if job.dqc_depth is not None:
        return dqc_model.circuit_len_us_from_depth(job.dqc_depth)
    if job.gate_count_1q is not None and job.gate_count_2q is not None:
        return dqc_model.circuit_len_us_from_gates(job.gate_count_1q, job.gate_count_2q)
    return float(job.dqc_circuit_len_us)


def _job_dqc_pub_count(job: JobSpec) -> int:
    return int(job.effective_dqc_pub_count())


def _job_dqc_shots_per_pub(job: JobSpec) -> int:
    return int(job.effective_dqc_shots_per_pub())


def _clean_metadata_float(value: float) -> float:
    cleaned = round(float(value), 15)
    if abs(cleaned) < 1e-18:
        return 0.0
    return cleaned


def _job_dqc_pub_specs(job: JobSpec) -> tuple[DQCPubSpec, ...]:
    pubs = getattr(job, "dqc_pubs", None)
    if not pubs:
        return ()
    return tuple(pubs)


def _dqc_pub_to_metadata(pub: DQCPubSpec, index: int) -> dict[str, Any]:
    pub_id = str(pub.pub_id or f"pub-{index}")
    return {
        "pub_index": int(index),
        "pub_id": pub_id,
        "shots": max(1, int(pub.shots)),
        "protected_lifetime_us": _clean_metadata_float(pub.protected_lifetime_us),
        "setup_s": _clean_metadata_float(pub.setup_s),
        "readout_reset_s": _clean_metadata_float(pub.readout_reset_s),
        "inter_pub_gap_s": _clean_metadata_float(pub.inter_pub_gap_s),
        "resource_occupied_s": (
            None
            if pub.resource_occupied_s is None
            else _clean_metadata_float(float(pub.resource_occupied_s))
        ),
        "parameter_bindings": max(1, int(pub.parameter_bindings)),
        "observable_groups": max(1, int(pub.observable_groups)),
        "qec_enabled": bool(pub.qec_enabled),
    }


def _dqc_pub_interval_contract(
    job: JobSpec,
    qem_cfg: QEMConfig | None,
    cutting_cfg: CircuitCuttingConfig | None,
) -> dict[str, Any] | None:
    pubs = _job_dqc_pub_specs(job)
    if not pubs:
        return None

    multiplier = _dqc_exec_multiplier(job, qem_cfg, cutting_cfg)
    cursor_s = 0.0
    protected_total_s = 0.0
    total_shots = 0
    shots_by_pub: list[int] = []
    occupied_intervals: list[dict[str, Any]] = []
    protected_intervals: list[dict[str, Any]] = []
    pub_meta: list[dict[str, Any]] = []

    for index, pub in enumerate(pubs):
        shots = max(1, int(pub.shots))
        total_shots += shots
        shots_by_pub.append(shots)
        pub_id = str(pub.pub_id or f"pub-{index}")
        setup_s = max(0.0, float(pub.setup_s)) * multiplier
        protected_s = max(0.0, float(pub.protected_lifetime_us)) * 1e-6 * multiplier
        readout_reset_s = max(0.0, float(pub.readout_reset_s)) * multiplier
        inter_pub_gap_s = max(0.0, float(pub.inter_pub_gap_s)) * multiplier
        period_s = protected_s + readout_reset_s
        start_s = cursor_s
        inferred_occupied_s = setup_s + float(shots) * period_s + inter_pub_gap_s
        if pub.resource_occupied_s is None:
            occupied_s = inferred_occupied_s
        else:
            measured_occupied_s = max(0.0, float(pub.resource_occupied_s)) * multiplier
            occupied_s = max(measured_occupied_s, setup_s + float(shots) * protected_s)
        protected_start_s = start_s + setup_s
        protected_end_s = protected_start_s
        if protected_s > 0.0 and shots > 0:
            protected_end_s = protected_start_s + float(shots - 1) * period_s + protected_s
        occupied_end_s = max(start_s + occupied_s, protected_end_s + inter_pub_gap_s)

        pub_meta.append(_dqc_pub_to_metadata(pub, index))
        occupied_intervals.append(
            {
                "pub_index": int(index),
                "pub_id": pub_id,
                "start_s": _clean_metadata_float(start_s),
                "end_s": _clean_metadata_float(occupied_end_s),
                "duration_s": _clean_metadata_float(occupied_end_s - start_s),
                "shots": shots,
            }
        )
        if bool(pub.qec_enabled) and protected_s > 0.0:
            protected_intervals.append(
                {
                    "pub_index": int(index),
                    "pub_id": pub_id,
                    "start_s": _clean_metadata_float(protected_start_s),
                    "protected_s": _clean_metadata_float(protected_s),
                    "period_s": _clean_metadata_float(period_s),
                    "repeat_count": shots,
                    "total_protected_s": _clean_metadata_float(float(shots) * protected_s),
                    "end_s": _clean_metadata_float(protected_end_s),
                    "qec_enabled": True,
                }
            )
            protected_total_s += float(shots) * protected_s
        cursor_s = occupied_end_s

    shots_homogeneous = len(set(shots_by_pub)) <= 1
    shots_per_pub = shots_by_pub[0] if shots_by_pub else _job_dqc_shots_per_pub(job)
    return {
        "dqc_pub_count": len(pubs),
        "dqc_shots_per_pub": shots_per_pub,
        "dqc_total_shots": total_shots,
        "dqc_pub_shots_homogeneous": shots_homogeneous,
        "dqc_pub_exec_multiplier": _clean_metadata_float(multiplier),
        "dqc_pubs": pub_meta,
        "dqc_resource_occupied_total_s": _clean_metadata_float(cursor_s),
        "dqc_resource_occupied_intervals": occupied_intervals,
        "qec_protected_lifetime_total_s": _clean_metadata_float(protected_total_s),
        "dqc_qec_protected_total_s": _clean_metadata_float(protected_total_s),
        "qec_protected_lifetime_intervals": protected_intervals,
    }


def _job_dqc_protected_total_s(
    job: JobSpec,
    dqc_model: IBMDQCModel,
    qem_cfg: QEMConfig | None,
    cutting_cfg: CircuitCuttingConfig | None,
) -> float:
    contract = _dqc_pub_interval_contract(job, qem_cfg, cutting_cfg)
    if contract is not None:
        return float(contract["qec_protected_lifetime_total_s"])
    dqc_pub_count = _job_dqc_pub_count(job)
    dqc_shots_per_pub = _job_dqc_shots_per_pub(job)
    dqc_circuit_len_us = float(_job_circuit_len_us(job, dqc_model))
    return float(
        dqc_circuit_len_us
        * dqc_pub_count
        * dqc_shots_per_pub
        * 1e-6
        * _dqc_exec_multiplier(job, qem_cfg, cutting_cfg)
    )


def _tx_meta(src: str, dst: str) -> dict[str, Any]:
    return {
        "route_src": src,
        "route_dst": dst,
        "route_mode": "shortest_path_latency",
    }
