"""Conversion from existing HCU Python objects to the frozen native schema.

This is the schema/lowering layer for the native engine boundary. It lowers
rich HCU Python objects into plain immutable structures for the native engine,
including compilation, QEM, circuit-cutting, and QEC stages around DQC
execution.
"""

from __future__ import annotations

import copy
import random
from dataclasses import is_dataclass
from typing import Any, Dict, Iterable, List, Optional

from hybridqc.simulator.workloads.arrivals import MMPP2Cfg, generate_mmpp2_arrivals, generate_poisson_arrivals
from hybridqc.subroutines.compilation import (
    COMPILATION_STAGES,
    CompilationConfig,
    complete_compilation,
    note_send_dqc,
    needs_compilation,
    payload_bytes as compilation_payload_bytes,
    stage_time_s as compilation_stage_time_s,
    start_compilation,
)
from hybridqc.subroutines.circuit_cutting import (
    CUT_POST_STAGES,
    CUT_PRE_STAGES,
    CircuitCuttingConfig,
    exec_multiplier as cutting_exec_multiplier,
    fragment_qubits as cutting_fragment_qubits,
    mark_post_completed as mark_cutting_post_completed,
    mark_prepared as mark_cutting_prepared,
    needs_pre as cutting_needs_pre,
    payload_bytes as cutting_payload_bytes,
    scheduler_fragments as cutting_scheduler_fragments,
    stage_time_s as cutting_stage_time_s,
)
from hybridqc.simulator.policies.batching import PolicyBase
from hybridqc.simulator.grounding import GroundingContext
from hybridqc.hcu.runtime_profiles import (
    ClassicalRuntimeModel,
    ControlRuntimeModel,
    DWaveQAModel,
    IBMDQCModel,
    StageRuntimeModel,
)
from hybridqc.simulator.engine.planning import DQCPlanCaps, order_dqc_batches, plan_dqc_batches_ffd
from hybridqc.subroutines.qec import (
    QECConfig,
    qec_calibrated_decode_estimate,
    qec_calibrated_model,
    qec_uses_full_stage,
)
from hybridqc.subroutines.qem import (
    QEM_POST_STAGES,
    QEM_PRE_STAGES,
    QEMConfig,
    exec_multiplier as qem_exec_multiplier,
    mark_applied,
    mark_calibrated,
    needs_calibration,
    payload_bytes as qem_payload_bytes,
    stage_time_s as qem_stage_time_s,
)
from hybridqc.subroutines.quality import TimeToTargetQualityModel
from hybridqc.simulator.engine.runtime import resolve_stage_device_and_duration
from hybridqc.hcu.topology import HCUCompleteGraph
from hybridqc.simulator.workloads.spec import DQCPubSpec, JobSpec, STAGES

from .interface import (
    NativeArrivalConfig,
    NativeConfig,
    NativeCircuitCuttingConfig,
    NativeCompilationConfig,
    NativeJobSpec,
    NativePolicyConfig,
    NativePlanningConfig,
    NativeQECConfig,
    NativeQEMConfig,
    NativeQualityConfig,
    NativeRuntimeConfig,
    NativeSimConfig,
    NativeStageTask,
)
from .graph import normalize_graph
from .replicas import ReplicaChooser, pick_node
from .schema_ids import BASE_ID, DEFAULT_SCHEMA_VERSION, STAGE_ID, base_node_name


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


class _ChoiceSimProxy:
    def node_workload(self, node: str) -> float:
        _ = node
        return 0.0


def _track_payload(job: JobSpec, label: str, bytes_payload: int) -> None:
    payloads = job.meta.setdefault("payload_bytes", {})
    payloads[str(label)] = int(bytes_payload)


def _task_requirements(
    job: JobSpec,
    stage: str,
    device: str,
    cutting_cfg: Optional[CircuitCuttingConfig],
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


def _dqc_exec_multiplier(job: JobSpec, qem_cfg: Optional[QEMConfig], cutting_cfg: Optional[CircuitCuttingConfig]) -> float:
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
    compilation_cfg: Optional[CompilationConfig],
    qem_cfg: Optional[QEMConfig],
    cutting_cfg: Optional[CircuitCuttingConfig],
    qec_cfg: Optional[QECConfig],
    policy: Optional[PolicyBase],
    classical_model: ClassicalRuntimeModel,
    stage_model: StageRuntimeModel,
    host_model: str,
    replica_chooser: Optional[ReplicaChooser] = None,
) -> tuple[str, float]:
    policy_use = policy or PolicyBase()
    sim_proxy = _ChoiceSimProxy()

    def choose_classical(j: JobSpec, st: str) -> str:
        return str(policy_use.choose_device_for_classical(j, st, sim_proxy))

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
    compilation_cfg: Optional[CompilationConfig],
    qem_cfg: Optional[QEMConfig],
    cutting_cfg: Optional[CircuitCuttingConfig],
) -> Optional[Dict[str, Any]]:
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


def _dqc_pub_to_metadata(pub: DQCPubSpec, index: int) -> Dict[str, Any]:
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
    qem_cfg: Optional[QEMConfig],
    cutting_cfg: Optional[CircuitCuttingConfig],
) -> Optional[Dict[str, Any]]:
    pubs = _job_dqc_pub_specs(job)
    if not pubs:
        return None

    multiplier = _dqc_exec_multiplier(job, qem_cfg, cutting_cfg)
    cursor_s = 0.0
    protected_total_s = 0.0
    total_shots = 0
    shots_by_pub: list[int] = []
    occupied_intervals: list[Dict[str, Any]] = []
    protected_intervals: list[Dict[str, Any]] = []
    pub_meta: list[Dict[str, Any]] = []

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
    qem_cfg: Optional[QEMConfig],
    cutting_cfg: Optional[CircuitCuttingConfig],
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


def normalize_sim_config(sim_cfg: Any) -> NativeSimConfig:
    return NativeSimConfig(
        horizon_s=float(getattr(sim_cfg, "horizon_s", 0.0)),
        seed=int(getattr(sim_cfg, "seed", 0)),
        dqc_allocation_mode=str(getattr(sim_cfg, "dqc_allocation_mode", "monolithic_cohort")),
        dqc_partition_count=int(getattr(sim_cfg, "dqc_partition_count", 1)),
        dqc_partition_qubits=int(getattr(sim_cfg, "dqc_partition_qubits", 0)),
    )


def normalize_policy(policy: Any) -> NativePolicyConfig:
    name = str(getattr(policy, "name", type(policy).__name__)).strip()
    params: Dict[str, Any] = {}
    cfg = getattr(policy, "cfg", None)
    if cfg is not None and is_dataclass(cfg):
        for field_name in cfg.__dataclass_fields__:
            params[field_name] = getattr(cfg, field_name)
    return NativePolicyConfig(name=name, params=params)


def build_native_config(
    *,
    graph: HCUCompleteGraph,
    sim_cfg: Any,
    policy: Any,
    qa_model: Optional[DWaveQAModel] = None,
    dqc_model: Optional[IBMDQCModel] = None,
    control_runtime: Optional[ControlRuntimeModel] = None,
    compilation_cfg: Optional[CompilationConfig] = None,
    qem_cfg: Optional[QEMConfig] = None,
    cutting_cfg: Optional[CircuitCuttingConfig] = None,
    qec_cfg: Optional[QECConfig] = None,
    arrival_cfg: Optional[Any] = None,
    quality_cfg: Optional[Any] = None,
    planning_cfg: Optional[Any] = None,
    metadata: Optional[Dict[str, Any]] = None,
) -> NativeConfig:
    meta = dict(metadata or {})
    if "py_random_stream" not in meta:
        seed = int(getattr(sim_cfg, "seed", 0))
        rng = random.Random(seed)
        # Native runtime consumes Python-compatible uniform draws for runtime
        # decisions such as compilation cache hits and QA early-exit sampling.
        meta["py_random_stream"] = [float(rng.random()) for _ in range(16384)]
    if qa_model is not None and "qa_program_time_s" not in meta:
        meta["qa_program_time_s"] = float(qa_model.program_time_s())
    if dqc_model is not None and "dqc_subjob_overhead_s" not in meta:
        meta["dqc_subjob_overhead_s"] = float(dqc_model.subjob_overhead_s)
    if qa_model is not None and "qa_model" not in meta:
        meta["qa_model"] = {
            "program_us": float(qa_model.program_us),
            "anneal_us": float(qa_model.anneal_us),
            "readout_us": float(qa_model.readout_us),
            "delay_us": float(qa_model.delay_us),
        }
    if dqc_model is not None and "dqc_model" not in meta:
        sub = getattr(dqc_model, "subroutines", None)
        meta["dqc_model"] = {
            "subjob_overhead_s": float(dqc_model.subjob_overhead_s),
            "rep_delay_us": float(dqc_model.rep_delay_us),
            "circuit_len_us": float(dqc_model.circuit_len_us),
            "gate_time_ns": float(dqc_model.gate_time_ns),
            "gate_time_1q_ns": float(dqc_model.gate_time_1q_ns),
            "gate_time_2q_ns": float(dqc_model.gate_time_2q_ns),
            "subroutines": (
                {
                    "shuttle_us": float(sub.shuttle_us),
                    "split_us": float(sub.split_us),
                    "merge_us": float(sub.merge_us),
                    "reorder_us": float(sub.reorder_us),
                    "measure_us": float(sub.measure_us),
                    "reset_us": float(sub.reset_us),
                    "feedback_us": float(sub.feedback_us),
                    "reload_us": float(sub.reload_us),
                    "per_depth_shuttles": float(sub.per_depth_shuttles),
                    "per_depth_reorders": float(sub.per_depth_reorders),
                    "per_circuit_splits": float(sub.per_circuit_splits),
                    "per_circuit_merges": float(sub.per_circuit_merges),
                    "per_shot_measure": float(sub.per_shot_measure),
                    "per_shot_reset": float(sub.per_shot_reset),
                    "per_shot_feedback": float(sub.per_shot_feedback),
                    "per_shot_reload": float(sub.per_shot_reload),
                    "fixed_circuit_overhead_us": float(sub.fixed_circuit_overhead_us),
                }
                if sub is not None
                else None
            ),
        }
    if control_runtime is not None and "control_runtime" not in meta:
        meta["control_runtime"] = {
            "controller_provider": str(control_runtime.controller_provider),
            "control_variant": str(control_runtime.control_variant),
            "qa_result_mode": str(control_runtime.qa_result_mode),
            "dqc_result_mode": str(control_runtime.dqc_result_mode),
            "qa_result_payload_scale": control_runtime.qa_result_payload_scale,
            "dqc_result_payload_scale": control_runtime.dqc_result_payload_scale,
            "dqc_ctrl_stage_extra_s": float(control_runtime.dqc_ctrl_stage_extra_s),
            "dqc_ctrl_postprocess_s": control_runtime.dqc_ctrl_postprocess_s,
            "qa_ctrl_program_s": control_runtime.qa_ctrl_program_s,
            "qa_ctrl_readout_s": control_runtime.qa_ctrl_readout_s,
            "qa_ctrl_readout_per_shot_s": control_runtime.qa_ctrl_readout_per_shot_s,
            "dqc_ctrl_stage_s": control_runtime.dqc_ctrl_stage_s,
            "dqc_ctrl_readout_s": float(control_runtime.dqc_ctrl_readout_s),
            "qec_ctrl_readout_s": control_runtime.qec_ctrl_readout_s,
            "qec_decode_s": control_runtime.qec_decode_s,
            "qec_ctrl_apply_s": control_runtime.qec_ctrl_apply_s,
        }
    grounding = GroundingContext.from_config(sim_cfg)
    if grounding.enabled and "grounding" not in meta:
        meta["grounding"] = {
            "enabled": True,
            "seed": int(grounding.seed),
            "dense_manifest_rows": 0,
            "link_profiles": grounding.link_profiles,
            "machine_profiles": grounding.machine_profiles,
            "fault_profiles": grounding.fault_profiles,
            "link_profile_by_stage": grounding.link_profile_by_stage,
            "machine_profile_by_stage": grounding.machine_profile_by_stage,
            "machine_profile_by_resource": grounding.machine_profile_by_resource,
            "fault_profile_by_stage": grounding.fault_profile_by_stage,
            "fault_profile_by_resource": grounding.fault_profile_by_resource,
        }

    return NativeConfig(
        schema_version=DEFAULT_SCHEMA_VERSION,
        graph=normalize_graph(graph),
        sim=normalize_sim_config(sim_cfg),
        policy=normalize_policy(policy),
        runtime=NativeRuntimeConfig(
            compilation=normalize_compilation_config(compilation_cfg),
            qem=normalize_qem_config(qem_cfg),
            cutting=normalize_cutting_config(cutting_cfg),
            qec=normalize_qec_config(qec_cfg),
            arrival=normalize_arrival_config(arrival_cfg, sim_cfg),
            quality=normalize_quality_config(quality_cfg),
            planning=normalize_planning_config(planning_cfg),
        ),
        metadata=meta,
    )


def normalize_compilation_config(cfg: Optional[CompilationConfig]) -> NativeCompilationConfig:
    if cfg is None:
        return NativeCompilationConfig()
    return NativeCompilationConfig(
        enabled=bool(cfg.enabled),
        variant=str(cfg.variant),
        compile_device=str(cfg.compile_device),
        per_dqc=bool(cfg.per_dqc),
        cache_enabled=bool(cfg.cache_enabled),
        cache_hit_rate=float(cfg.cache_hit_rate),
        cache_hit_factor=float(cfg.cache_hit_factor),
        compile_error_budget=float(cfg.compile_error_budget),
        max_2q_gate_count=int(cfg.max_2q_gate_count),
        max_depth=int(cfg.max_depth),
        target_basis_size=int(cfg.target_basis_size),
        routing_heuristic=str(cfg.routing_heuristic),
        approximation_level=float(cfg.approximation_level),
        calibration_change_rate=float(cfg.calibration_change_rate),
        parameter_only_recompile=bool(cfg.parameter_only_recompile),
        topology_signature=str(cfg.topology_signature),
        calibration_signature=str(cfg.calibration_signature),
        structure_signature=str(cfg.structure_signature),
        output_depth_factor=float(cfg.output_depth_factor),
        output_2q_gate_factor=float(cfg.output_2q_gate_factor),
        accelerator_mode=str(cfg.accelerator_mode),
        compile_workers=int(cfg.compile_workers),
    )


def normalize_qem_config(cfg: Optional[QEMConfig]) -> NativeQEMConfig:
    if cfg is None:
        return NativeQEMConfig()
    return NativeQEMConfig(
        enabled=bool(cfg.enabled),
        variant=str(cfg.variant),
        calibration_device=str(cfg.calibration_device),
        apply_device=str(cfg.apply_device),
        calibrate_once=bool(cfg.calibrate_once),
        execution_multiplier=float(qem_exec_multiplier(cfg)),
        sample_overhead=float(cfg.sample_overhead),
        variance_overhead=float(cfg.variance_overhead),
        bias_reduction=float(cfg.bias_reduction),
        target_confidence=float(cfg.target_confidence),
        noise_drift_rate=float(cfg.noise_drift_rate),
        calibration_refresh_s=float(cfg.calibration_refresh_s),
        stabilization_overhead_s=float(cfg.stabilization_overhead_s),
        calibration_failure_rate=float(cfg.calibration_failure_rate),
        dynamic_circuit=bool(cfg.dynamic_circuit),
        measurement_channel_factor=float(cfg.measurement_channel_factor),
        crosstalk_factor=float(cfg.crosstalk_factor),
        logical_qem=bool(cfg.logical_qem),
        logical_noise_scale=float(cfg.logical_noise_scale),
    )


def normalize_cutting_config(cfg: Optional[CircuitCuttingConfig]) -> NativeCircuitCuttingConfig:
    if cfg is None:
        return NativeCircuitCuttingConfig()
    return NativeCircuitCuttingConfig(
        enabled=bool(cfg.enabled),
        variant=str(cfg.variant),
        optimizer_device=str(cfg.optimizer_device),
        reconstruction_device=str(cfg.reconstruction_device),
        precompute_once=bool(cfg.precompute_once),
        execution_model=str(cfg.execution_model),
        scheduling_mode=str(cfg.scheduling_mode),
        qpd_gamma=float(cfg.qpd_gamma),
        max_gamma=float(cfg.max_gamma),
        cut_search_timeout_s=float(cfg.cut_search_timeout_s),
        max_backjumps=int(cfg.max_backjumps),
        gate_lo=bool(cfg.gate_lo),
        wire_lo=bool(cfg.wire_lo),
        distributed_reconstruction=bool(cfg.distributed_reconstruction),
        reconstruction_workers=int(cfg.reconstruction_workers),
        fanin_tree_depth=int(cfg.fanin_tree_depth),
        shuffle_bandwidth_Bps=float(cfg.shuffle_bandwidth_Bps),
        fragment_heterogeneity=float(cfg.fragment_heterogeneity),
        hardware_max_qubits=int(cfg.hardware_max_qubits),
        hardware_max_depth=int(cfg.hardware_max_depth),
        fidelity_budget=float(cfg.fidelity_budget),
        qaoa_sampling_mode=bool(cfg.qaoa_sampling_mode),
        shot_allocation_strategy=str(cfg.shot_allocation_strategy),
    )


def normalize_qec_config(cfg: Optional[QECConfig]) -> NativeQECConfig:
    if cfg is None:
        return NativeQECConfig()
    calibration = qec_calibrated_model(cfg)
    calibration_meta: dict[str, Any] = {}
    if calibration is not None:
        calibration_job = JobSpec(job_id=-1, dqc_logical_qubits=max(1, int(cfg.code_distance)))
        estimate = qec_calibrated_decode_estimate(calibration_job, cfg, track_state=True)
        if estimate is not None:
            calibration_meta = dict(calibration_job.meta)
    return NativeQECConfig(
        enabled=bool(cfg.enabled),
        model=str(cfg.model),
        mode=str(cfg.mode),
        full_stage_executor=str(cfg.full_stage_executor),
        rounds=int(cfg.rounds),
        cycle_s=float(cfg.cycle_s),
        interval_scope=str(getattr(cfg, "interval_scope", "stage")),
        interval_batch_executions=int(getattr(cfg, "interval_batch_executions", 1)),
        ctrl_readout_s=float(cfg.ctrl_readout_s),
        decode_s=float(cfg.decode_s),
        ctrl_apply_s=float(cfg.ctrl_apply_s),
        syndrome_bytes=int(cfg.syndrome_bytes),
        feedback_bytes=int(cfg.feedback_bytes),
        backlog_limit=int(cfg.backlog_limit),
        decode_batch_syndromes=int(cfg.decode_batch_syndromes),
        decode_scale=float(cfg.decode_scale),
        transfer_scale=float(cfg.transfer_scale),
        controller_scale=float(cfg.controller_scale),
        neural_model_load_s=float(cfg.neural_model_load_s),
        decode_reference_syndromes=int(cfg.decode_reference_syndromes),
        decode_reference_distance=int(cfg.decode_reference_distance),
        bp_iterations=int(cfg.bp_iterations),
        neural_model_params_m=float(cfg.neural_model_params_m),
        fluid_reference_active_dqc=int(cfg.fluid_reference_active_dqc),
        fluid_max_rho=float(cfg.fluid_max_rho),
        decoder=str(cfg.decoder),
        decode_device=str(cfg.decode_device),
        compute_mode=str(cfg.compute_mode),
        machine_provider=str(calibration_meta.get("qec_machine_provider", cfg.machine_provider)),
        allocation_profile=str(calibration_meta.get("qec_allocation_profile", cfg.allocation_profile)),
        decoder_provider=str(calibration_meta.get("qec_decoder_provider", cfg.decoder_provider)),
        decoder_backend=str(calibration_meta.get("qec_decoder_backend", cfg.decoder_backend)),
        calibration_version=str(
            calibration_meta.get(
                "qec_calibration_version",
                calibration.calibration_version if calibration is not None else cfg.calibration_version,
            )
        ),
        physical_error=float(cfg.physical_error),
        calibrated_decode_intercept_s=float(calibration.intercept_s) if calibration is not None else 0.0,
        calibrated_decode_distance_exp=float(calibration.distance_exp) if calibration is not None else 0.0,
        calibrated_decode_rounds_exp=float(calibration.rounds_exp) if calibration is not None else 0.0,
        calibrated_decode_batch_exp=float(calibration.batch_exp) if calibration is not None else 0.0,
        calibrated_decode_physical_error_exp=float(calibration.physical_error_exp)
        if calibration is not None
        else 0.0,
        calibrated_decode_unit_kind=str(calibration.unit_kind) if calibration is not None else "",
        calibrated_decode_source=str(calibration.source) if calibration is not None else "",
        calibrated_add_neural_model_load=bool(calibration.add_neural_model_load)
        if calibration is not None
        else False,
        code_family=str(cfg.code_family),
        code_distance=int(cfg.code_distance),
        syndrome_bits_per_check=float(cfg.syndrome_bits_per_check),
        feedback_bits_per_data_qubit=float(cfg.feedback_bits_per_data_qubit),
        code_rate=float(cfg.code_rate),
        code_instances=int(cfg.code_instances),
        code_data_qubits=int(cfg.code_data_qubits),
        code_checks=int(cfg.code_checks),
        hgp_n1=int(cfg.hgp_n1),
        hgp_k1=int(cfg.hgp_k1),
        hgp_n2=int(cfg.hgp_n2),
        hgp_k2=int(cfg.hgp_k2),
        window_rounds=int(cfg.window_rounds),
        overlap_rounds=int(cfg.overlap_rounds),
        commit_delay_rounds=int(cfg.commit_delay_rounds),
        parallel_windows=int(cfg.parallel_windows),
        stream_latency_s=float(cfg.stream_latency_s),
        feedforward_delay_s=float(cfg.feedforward_delay_s),
        decoder_timeout_s=float(cfg.decoder_timeout_s),
        logical_error_per_round=float(cfg.logical_error_per_round),
        speculation_accuracy=float(cfg.speculation_accuracy),
        misprediction_penalty_s=float(cfg.misprediction_penalty_s),
        bp_osd_order=int(cfg.bp_osd_order),
        check_weight=int(cfg.check_weight),
        variable_degree=int(cfg.variable_degree),
        syndrome_circuit_depth=int(cfg.syndrome_circuit_depth),
        ancilla_qubits=int(cfg.ancilla_qubits),
        loss_detection_rate=float(cfg.loss_detection_rate),
        erasure_conversion_gain=float(cfg.erasure_conversion_gain),
    )


def normalize_arrival_config(cfg: Optional[Any], sim_cfg: Any) -> NativeArrivalConfig:
    if cfg is None:
        return NativeArrivalConfig(horizon_s=float(getattr(sim_cfg, "horizon_s", 0.0)))
    if isinstance(cfg, NativeArrivalConfig):
        return cfg
    return NativeArrivalConfig(
        mode=str(getattr(cfg, "mode", "static")),
        horizon_s=float(getattr(cfg, "horizon_s", getattr(sim_cfg, "horizon_s", 0.0))),
        rate_per_s=float(getattr(cfg, "rate_per_s", 0.0)),
        mmpp_lambda0=float(getattr(cfg, "lambda0", 0.02)),
        mmpp_lambda1=float(getattr(cfg, "lambda1", 0.20)),
        mmpp_q01=float(getattr(cfg, "q01", 0.02)),
        mmpp_q10=float(getattr(cfg, "q10", 0.05)),
    )


def normalize_quality_config(cfg: Optional[Any]) -> NativeQualityConfig:
    if cfg is None:
        return NativeQualityConfig()
    if isinstance(cfg, NativeQualityConfig):
        return cfg
    return NativeQualityConfig(
        enabled=bool(getattr(cfg, "enabled", True)),
        p1=float(getattr(cfg, "p1", 0.01)),
        threshold=float(getattr(cfg, "threshold", 0.90)),
        mode=str(getattr(cfg, "mode", "threshold")),
    )


def normalize_planning_config(cfg: Optional[Any]) -> NativePlanningConfig:
    if cfg is None:
        return NativePlanningConfig()
    if isinstance(cfg, NativePlanningConfig):
        return cfg
    return NativePlanningConfig(
        enabled=bool(getattr(cfg, "enabled", True)),
        rule=str(getattr(cfg, "rule", "spt")),
        max_tasks=int(getattr(cfg, "max_tasks", 32)),
        max_total_exec=int(getattr(cfg, "max_total_exec", 2_000_000)),
        max_batch_pred_time_s=float(getattr(cfg, "max_batch_pred_time_s", 6.0)),
    )


def _make_task(
    *,
    stage: str,
    device: str,
    duration_s: float,
    mem_gb: float = 0.0,
    qubits: int = 0,
    payload_bytes: int = 0,
    meta: Optional[Dict[str, Any]] = None,
) -> NativeStageTask:
    meta_out = dict(meta or {})
    base = _base_node_name(str(device))
    if base in BASE_ID:
        meta_out.setdefault("bind_base", base)
    return NativeStageTask(
        stage=stage,
        device=device,
        duration_s=max(0.0, float(duration_s)),
        mem_gb=max(0.0, float(mem_gb)),
        qubits=max(0, int(qubits)),
        payload_bytes=max(0, int(payload_bytes)),
        stage_id=int(STAGE_ID.get(str(stage), 0)),
        device_base_id=int(BASE_ID.get(base, 0)),
        meta=meta_out,
    )


def _tx_meta(src: str, dst: str) -> Dict[str, Any]:
    return {
        "route_src": src,
        "route_dst": dst,
        "route_mode": "shortest_path_latency",
    }


def _apply_arrivals(jobs: List[JobSpec], sim_horizon_s: float, arrival_cfg: Optional[Any]) -> None:
    if not jobs:
        return
    cfg = normalize_arrival_config(arrival_cfg, type("S", (), {"horizon_s": sim_horizon_s})())
    mode = str(cfg.mode).strip().lower()
    if mode in ("", "static"):
        return
    import random

    rng = random.Random(7)
    n = len(jobs)
    times: List[float] = []
    if mode == "poisson":
        horizon = max(cfg.horizon_s, sim_horizon_s, 1.0)
        rate = max(1e-9, cfg.rate_per_s)
        while len(times) < n:
            times.extend(generate_poisson_arrivals(rng, horizon, rate))
            horizon *= 2.0
        times = sorted(times)[:n]
    elif mode == "mmpp2":
        horizon = max(cfg.horizon_s, sim_horizon_s, 1.0)
        mmpp = MMPP2Cfg(
            lambda0=cfg.mmpp_lambda0,
            lambda1=cfg.mmpp_lambda1,
            q01=cfg.mmpp_q01,
            q10=cfg.mmpp_q10,
        )
        while len(times) < n:
            times.extend(generate_mmpp2_arrivals(rng, horizon, mmpp))
            horizon *= 2.0
        times = sorted(times)[:n]
    else:
        return
    for job, at_s in zip(sorted(jobs, key=lambda j: int(j.job_id)), times):
        job.arrive_time_s = float(at_s)


def _apply_planning(jobs: List[JobSpec], dqc_model: IBMDQCModel, planning_cfg: Optional[Any]) -> List[JobSpec]:
    cfg = normalize_planning_config(planning_cfg)
    if not cfg.enabled:
        return jobs
    dqc_jobs = [j for j in jobs if "DQC" in tuple(j.pipeline or STAGES)]
    if not dqc_jobs:
        return jobs
    caps = DQCPlanCaps(
        max_tasks=cfg.max_tasks,
        max_total_exec=cfg.max_total_exec,
        max_batch_pred_time_s=cfg.max_batch_pred_time_s,
    )
    batches = plan_dqc_batches_ffd(dqc_jobs, dqc_model, caps)
    jobs_by_id = {int(j.job_id): j for j in jobs}
    ordered_batches = order_dqc_batches(jobs_by_id, dqc_model, batches, rule=cfg.rule)
    rank: Dict[int, int] = {}
    idx = 0
    for batch in ordered_batches:
        for jid in batch:
            rank[int(jid)] = idx
            idx += 1
    return sorted(jobs, key=lambda j: (rank.get(int(j.job_id), 10**9), float(j.arrive_time_s), int(j.job_id)))


def _should_skip_dqc_via_quality(job: JobSpec, quality_cfg: Optional[Any]) -> bool:
    return _should_skip_dqc_via_quality_with_rng(job, quality_cfg, random.Random(int(job.job_id)))


def _should_skip_dqc_via_quality_with_rng(
    job: JobSpec,
    quality_cfg: Optional[Any],
    rng: random.Random,
) -> bool:
    cfg = normalize_quality_config(quality_cfg)
    if not cfg.enabled:
        return False
    if "QA" not in tuple(job.pipeline or STAGES) or "DQC" not in tuple(job.pipeline or STAGES):
        return False
    model = TimeToTargetQualityModel(p1=cfg.p1, threshold=cfg.threshold, mode=cfg.mode)
    return bool(model.should_skip_dqc(job, int(job.qa_shots), rng))


def _lower_job_to_tasks(
    job: JobSpec,
    *,
    graph: HCUCompleteGraph,
    qa_model: DWaveQAModel,
    dqc_model: IBMDQCModel,
    control_runtime: ControlRuntimeModel,
    compilation_cfg: Optional[CompilationConfig] = None,
    qem_cfg: Optional[QEMConfig] = None,
    cutting_cfg: Optional[CircuitCuttingConfig] = None,
    qec_cfg: Optional[QECConfig] = None,
    quality_cfg: Optional[Any] = None,
    policy: Optional[PolicyBase] = None,
    classical_model: Optional[ClassicalRuntimeModel] = None,
    stage_model: Optional[StageRuntimeModel] = None,
    host_model: str = "ops",
    rng: Optional[random.Random] = None,
    replica_chooser: Optional[ReplicaChooser] = None,
) -> List[NativeStageTask]:
    tasks: List[NativeStageTask] = []
    pipeline = tuple(job.pipeline or STAGES)
    rng = rng or random.Random(0)

    classical_model = classical_model or ClassicalRuntimeModel()
    stage_model = stage_model or StageRuntimeModel()
    dqc_multiplier = _dqc_exec_multiplier(job, qem_cfg, cutting_cfg)

    def append_resolved_task(stage_name: str, *, extra_meta: Optional[Dict[str, Any]] = None) -> None:
        dev, dur = _resolve_stage(
            job=job,
            stage=stage_name,
            graph=graph,
            qa_model=qa_model,
            dqc_model=dqc_model,
            control_runtime=control_runtime,
            compilation_cfg=compilation_cfg,
            qem_cfg=qem_cfg,
            cutting_cfg=cutting_cfg,
            qec_cfg=qec_cfg,
            policy=policy,
            classical_model=classical_model,
            stage_model=stage_model,
            host_model=host_model,
            replica_chooser=replica_chooser,
        )
        mem_gb, qubits = _task_requirements(job, stage_name, dev, cutting_cfg)
        payload = int(job.meta.get("payload_bytes", {}).get(stage_name, 0))
        route_meta = _route_meta_for_stage(
            job=job,
            stage=stage_name,
            device=dev,
            graph=graph,
            control_runtime=control_runtime,
            compilation_cfg=compilation_cfg,
            qem_cfg=qem_cfg,
            cutting_cfg=cutting_cfg,
        )
        tasks.append(
            _make_task(
                stage=stage_name,
                device=dev,
                duration_s=dur,
                mem_gb=mem_gb,
                qubits=qubits,
                payload_bytes=payload,
                meta={**(route_meta or {}), **(extra_meta or {})},
            )
        )

    for stage in pipeline:
        if stage == "SEND_DQC":
            if compilation_cfg is not None and compilation_cfg.enabled:
                note_send_dqc(job, compilation_cfg)
                if needs_compilation(job, compilation_cfg):
                    # Mirror HCUGraphSim's seeded cache decision so the lowered
                    # task stream is directly comparable to the Python runtime.
                    start_compilation(job, compilation_cfg, rng.random())
                    send_count = int(job.meta.get("dqc_send_count", 0))
                    for comp_stage in COMPILATION_STAGES:
                        cache_hit = bool(job.meta.get("compilation_cache_hit", False))
                        job.meta["compilation_cache_hit"] = False
                        uncached_duration_s = float(compilation_stage_time_s(job, compilation_cfg, comp_stage))
                        job.meta["compilation_cache_hit"] = cache_hit
                        extra_meta: Dict[str, Any] = {
                            "compilation_chain_key": send_count,
                            "compilation_uncached_duration_s": uncached_duration_s,
                        }
                        if comp_stage == COMPILATION_STAGES[0]:
                            extra_meta["compilation_chain_start"] = True
                        if comp_stage == COMPILATION_STAGES[-1]:
                            extra_meta["compilation_chain_end"] = True
                        append_resolved_task(comp_stage, extra_meta=extra_meta)
                    if compilation_cfg.per_dqc:
                        job.meta["compilation_compiled_send_count"] = send_count + 1
                    else:
                        job.meta["compilation_compiled_send_count"] = 1
            if cutting_cfg is not None and cutting_cfg.enabled and cutting_needs_pre(job, cutting_cfg):
                for cut_stage in CUT_PRE_STAGES:
                    append_resolved_task(cut_stage)
                mark_cutting_prepared(job, cutting_cfg)
            if qem_cfg is not None and qem_cfg.enabled and needs_calibration(job, qem_cfg):
                for qem_stage in QEM_PRE_STAGES:
                    append_resolved_task(qem_stage)
                mark_calibrated(job, qem_cfg)
            append_resolved_task(stage)
            continue

        if stage == "DQC_CTRL_STAGE":
            dev, dur = _resolve_stage(
                job=job,
                stage=stage,
                graph=graph,
                qa_model=qa_model,
                dqc_model=dqc_model,
                control_runtime=control_runtime,
                compilation_cfg=compilation_cfg,
                qem_cfg=qem_cfg,
                cutting_cfg=cutting_cfg,
                qec_cfg=qec_cfg,
                policy=policy,
                classical_model=classical_model,
                stage_model=stage_model,
                host_model=host_model,
                replica_chooser=replica_chooser,
            )
            pred_pub_contract = _dqc_pub_interval_contract(job, qem_cfg, cutting_cfg)
            if pred_pub_contract is not None:
                pred_exec_units = int(pred_pub_contract["dqc_total_shots"])
                pred_exec_s = float(pred_pub_contract["dqc_resource_occupied_total_s"])
            else:
                pred_pub_count = _job_dqc_pub_count(job)
                pred_shots_per_pub = _job_dqc_shots_per_pub(job)
                pred_exec_units = pred_pub_count * pred_shots_per_pub
                pred_per_circuit_us, pred_per_shot_us = dqc_model.overheads_us(job)
                pred_circuit_len_us = _job_circuit_len_us(job, dqc_model)
                pred_exec_s = dqc_model.exec_time_s(
                    pred_pub_count,
                    pred_shots_per_pub,
                    circuit_len_us=pred_circuit_len_us,
                    per_circuit_overhead_us=pred_per_circuit_us,
                    per_shot_overhead_us=pred_per_shot_us,
                )
            tasks.append(
                _make_task(
                    stage=stage,
                    device=dev,
                    duration_s=dur,
                    meta={
                        "dqc_batch_exec_units": pred_exec_units,
                        "dqc_batch_pred_s": float(pred_exec_s),
                    },
                )
            )
            continue

        if stage == "DQC":
            dev, _ = _resolve_stage(
                job=job,
                stage=stage,
                graph=graph,
                qa_model=qa_model,
                dqc_model=dqc_model,
                control_runtime=control_runtime,
                compilation_cfg=compilation_cfg,
                qem_cfg=qem_cfg,
                cutting_cfg=cutting_cfg,
                qec_cfg=qec_cfg,
                policy=policy,
                classical_model=classical_model,
                stage_model=stage_model,
                host_model=host_model,
                replica_chooser=replica_chooser,
            )
            circuit_len_us = _job_circuit_len_us(job, dqc_model)
            per_circuit_overhead_us, per_shot_overhead_us = dqc_model.overheads_us(job)
            pub_count = _job_dqc_pub_count(job)
            shots_per_pub = _job_dqc_shots_per_pub(job)
            pub_contract = _dqc_pub_interval_contract(job, qem_cfg, cutting_cfg)
            if pub_contract is not None:
                dur = float(pub_contract["dqc_resource_occupied_total_s"])
            else:
                dur = dqc_model.exec_time_s(
                    pub_count,
                    shots_per_pub,
                    circuit_len_us=circuit_len_us,
                    per_circuit_overhead_us=per_circuit_overhead_us,
                    per_shot_overhead_us=per_shot_overhead_us,
                ) * dqc_multiplier
            if qec_cfg is not None and qec_uses_full_stage(qec_cfg):
                active_exec_s = _job_dqc_protected_total_s(
                    job, dqc_model, qem_cfg, cutting_cfg
                )
                dur = max(0.0, active_exec_s)
            _, qubits = _task_requirements(job, stage, dev, cutting_cfg)
            tasks.append(
                _make_task(
                    stage=stage,
                    device=dev,
                    duration_s=dur,
                    qubits=qubits,
                )
            )
            continue

        if stage == "DQC_CTRL_READOUT":
            append_resolved_task(stage)
            continue

        if stage == "RECV_DQC":
            append_resolved_task(stage)
            if qem_cfg is not None and qem_cfg.enabled:
                for qem_stage in QEM_POST_STAGES:
                    append_resolved_task(qem_stage)
                mark_applied(job, qem_cfg)
            if cutting_cfg is not None and cutting_cfg.enabled:
                for cut_stage in CUT_POST_STAGES:
                    append_resolved_task(cut_stage)
                mark_cutting_post_completed(job, cutting_cfg)
            continue

        append_resolved_task(stage)
    return tasks


def normalize_jobs(
    jobs: Iterable[JobSpec],
    *,
    graph: HCUCompleteGraph,
    qa_model: Optional[DWaveQAModel] = None,
    dqc_model: Optional[IBMDQCModel] = None,
    control_runtime: Optional[ControlRuntimeModel] = None,
    compilation_cfg: Optional[CompilationConfig] = None,
    qem_cfg: Optional[QEMConfig] = None,
    cutting_cfg: Optional[CircuitCuttingConfig] = None,
    qec_cfg: Optional[QECConfig] = None,
    arrival_cfg: Optional[Any] = None,
    quality_cfg: Optional[Any] = None,
    planning_cfg: Optional[Any] = None,
    policy: Optional[PolicyBase] = None,
    classical_model: Optional[ClassicalRuntimeModel] = None,
    stage_model: Optional[StageRuntimeModel] = None,
    host_model: str = "ops",
    sim_seed: int = 0,
) -> List[NativeJobSpec]:
    qa_model = qa_model or DWaveQAModel()
    dqc_model = dqc_model or IBMDQCModel()
    control_runtime = control_runtime or ControlRuntimeModel()
    job_locals = [copy.deepcopy(job) for job in jobs]
    _apply_arrivals(job_locals, 0.0, arrival_cfg)
    job_locals = _apply_planning(job_locals, dqc_model, planning_cfg)
    out: List[NativeJobSpec] = []
    lowering_rng = random.Random(int(sim_seed))
    replica_chooser = ReplicaChooser(graph)
    for job_local in job_locals:
        dqc_pub_contract = _dqc_pub_interval_contract(job_local, qem_cfg, cutting_cfg)
        dqc_pub_count = (
            int(dqc_pub_contract["dqc_pub_count"])
            if dqc_pub_contract is not None
            else _job_dqc_pub_count(job_local)
        )
        dqc_shots_per_pub = (
            int(dqc_pub_contract["dqc_shots_per_pub"])
            if dqc_pub_contract is not None
            else _job_dqc_shots_per_pub(job_local)
        )
        dqc_circuit_len_us = float(_job_circuit_len_us(job_local, dqc_model))
        dqc_protected_total_s = _job_dqc_protected_total_s(
            job_local, dqc_model, qem_cfg, cutting_cfg
        )
        tasks = tuple(
            _lower_job_to_tasks(
                job_local,
                graph=graph,
                qa_model=qa_model,
                dqc_model=dqc_model,
                control_runtime=control_runtime,
                compilation_cfg=compilation_cfg,
                qem_cfg=qem_cfg,
                cutting_cfg=cutting_cfg,
                qec_cfg=qec_cfg,
                quality_cfg=quality_cfg,
                policy=policy,
                classical_model=classical_model,
                stage_model=stage_model,
                host_model=host_model,
                rng=lowering_rng,
                replica_chooser=replica_chooser,
            )
        )
        out.append(
            NativeJobSpec(
                job_id=int(job_local.job_id),
                arrive_time_s=float(job_local.arrive_time_s),
                workload=str(job_local.workload),
                tasks=tasks,
                meta={
                    "pipeline": list(job_local.pipeline or STAGES),
                    "conversion_mode": "subroutine_aware_stage_lowering",
                    "qa_shots": int(job_local.qa_shots),
                    "dqc_pub_count": dqc_pub_count,
                    "dqc_shots_per_pub": dqc_shots_per_pub,
                    "dqc_parameter_bindings_per_pub": int(
                        job_local.dqc_parameter_bindings_per_pub
                    ),
                    "dqc_observable_groups_per_pub": int(
                        job_local.dqc_observable_groups_per_pub
                    ),
                    "dqc_runtime_execution_mode": str(job_local.dqc_runtime_execution_mode),
                    "dqc_num_circuits": dqc_pub_count,
                    "dqc_shots": dqc_shots_per_pub,
                    "dqc_circuit_len_us": dqc_circuit_len_us,
                    "dqc_active_exec_total_s": float(dqc_protected_total_s),
                    **(dqc_pub_contract or {}),
                    "dqc_logical_qubits": int(job_local.dqc_logical_qubits),
                    "cutting_fragment_qubits": (
                        int(cutting_fragment_qubits(job_local, cutting_cfg))
                        if cutting_cfg is not None and cutting_cfg.enabled
                        else int(job_local.dqc_logical_qubits)
                    ),
                    "cutting_scheduler_fragments": (
                        int(cutting_scheduler_fragments(job_local, cutting_cfg))
                        if cutting_cfg is not None and cutting_cfg.enabled
                        else 1
                    ),
                    "subroutines_lowered": {
                        "compilation": bool(compilation_cfg is not None and compilation_cfg.enabled),
                        "qem": bool(qem_cfg is not None and qem_cfg.enabled),
                        "cutting": bool(cutting_cfg is not None and cutting_cfg.enabled),
                        "qec": bool(qec_cfg is not None and qec_cfg.enabled),
                        "quality": bool(quality_cfg is not None and normalize_quality_config(quality_cfg).enabled),
                        "planning": bool(planning_cfg is not None and normalize_planning_config(planning_cfg).enabled),
                        "arrival": bool(arrival_cfg is not None and normalize_arrival_config(arrival_cfg, type('S', (), {'horizon_s': 0.0})()).mode != "static"),
                    },
                    **(
                        {"qa_success_p": float(job_local.meta["qa_success_p"])}
                        if "qa_success_p" in job_local.meta
                        else {}
                    ),
                },
            )
        )
    return out


__all__ = [
    "normalize_arrival_config",
    "build_native_config",
    "normalize_compilation_config",
    "normalize_cutting_config",
    "normalize_graph",
    "normalize_jobs",
    "normalize_policy",
    "normalize_planning_config",
    "normalize_qec_config",
    "normalize_qem_config",
    "normalize_quality_config",
    "normalize_sim_config",
]
