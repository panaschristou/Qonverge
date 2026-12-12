"""Native job and stage-task lowering."""

from __future__ import annotations

import copy
from collections.abc import Iterable, Mapping
from typing import Any

from hybridqc.hcu.runtime_profiles import (
    ClassicalRuntimeModel,
    ControlRuntimeModel,
    DWaveQAModel,
    IBMDQCModel,
    StageRuntimeModel,
)
from hybridqc.hcu.topology import HCUCompleteGraph
from hybridqc.modeling.workload import STAGES, JobSpec
from hybridqc.subroutines.circuit_cutting import (
    CUT_POST_STAGES,
    CUT_PRE_STAGES,
    CircuitCuttingConfig,
)
from hybridqc.subroutines.circuit_cutting import (
    fragment_qubits as cutting_fragment_qubits,
)
from hybridqc.subroutines.circuit_cutting import (
    mark_post_completed as mark_cutting_post_completed,
)
from hybridqc.subroutines.circuit_cutting import (
    mark_prepared as mark_cutting_prepared,
)
from hybridqc.subroutines.circuit_cutting import (
    needs_pre as cutting_needs_pre,
)
from hybridqc.subroutines.circuit_cutting import (
    scheduler_fragments as cutting_scheduler_fragments,
)
from hybridqc.subroutines.compilation import (
    COMPILATION_STAGES,
    CompilationConfig,
    needs_compilation,
    note_send_dqc,
)
from hybridqc.subroutines.compilation import (
    stage_time_s as compilation_stage_time_s,
)
from hybridqc.subroutines.qec import QECConfig, qec_uses_full_stage
from hybridqc.subroutines.qem import (
    QEM_POST_STAGES,
    QEM_PRE_STAGES,
    QEMConfig,
    mark_applied,
    mark_calibrated,
    needs_calibration,
)

from ..schema import NativeJobSpec, NativePolicyConfig, NativeStageTask
from ..schema.ids import BASE_ID, STAGE_ID
from .common import (
    _base_node_name,
    _dqc_exec_multiplier,
    _dqc_pub_interval_contract,
    _job_circuit_len_us,
    _job_dqc_protected_total_s,
    _job_dqc_pub_count,
    _job_dqc_shots_per_pub,
    _resolve_stage,
    _route_meta_for_stage,
    _task_requirements,
)
from .planning import normalize_planning_config
from .quality import _build_quality_load_shedding_contract, normalize_quality_config
from .replicas import ReplicaChooser
from .subroutines import normalize_arrival_config


def _make_task(
    *,
    stage: str,
    device: str,
    duration_s: float,
    mem_gb: float = 0.0,
    qubits: int = 0,
    payload_bytes: int = 0,
    meta: dict[str, Any] | None = None,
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


def _lower_job_to_tasks(
    job: JobSpec,
    *,
    graph: HCUCompleteGraph,
    qa_model: DWaveQAModel,
    dqc_model: IBMDQCModel,
    control_runtime: ControlRuntimeModel,
    compilation_cfg: CompilationConfig | None = None,
    qem_cfg: QEMConfig | None = None,
    cutting_cfg: CircuitCuttingConfig | None = None,
    qec_cfg: QECConfig | None = None,
    quality_cfg: Any | None = None,
    classical_model: ClassicalRuntimeModel | None = None,
    stage_model: StageRuntimeModel | None = None,
    host_model: str = "ops",
    replica_chooser: ReplicaChooser | None = None,
) -> list[NativeStageTask]:
    tasks: list[NativeStageTask] = []
    pipeline = tuple(job.pipeline or STAGES)
    classical_model = classical_model or ClassicalRuntimeModel()
    stage_model = stage_model or StageRuntimeModel()
    dqc_multiplier = _dqc_exec_multiplier(job, qem_cfg, cutting_cfg)

    def append_resolved_task(stage_name: str, *, extra_meta: dict[str, Any] | None = None) -> None:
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
                    # Cache selection is a runtime decision in the v2 engine.
                    # Emit the complete uncached source chain as authority.
                    job.meta["compilation_cache_hit"] = False
                    send_count = int(job.meta.get("dqc_send_count", 0))
                    for comp_stage in COMPILATION_STAGES:
                        uncached_duration_s = float(
                            compilation_stage_time_s(job, compilation_cfg, comp_stage)
                        )
                        extra_meta: dict[str, Any] = {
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
            if (
                cutting_cfg is not None
                and cutting_cfg.enabled
                and cutting_needs_pre(job, cutting_cfg)
            ):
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
                dur = (
                    dqc_model.exec_time_s(
                        pub_count,
                        shots_per_pub,
                        circuit_len_us=circuit_len_us,
                        per_circuit_overhead_us=per_circuit_overhead_us,
                        per_shot_overhead_us=per_shot_overhead_us,
                    )
                    * dqc_multiplier
                )
            if qec_cfg is not None and qec_uses_full_stage(qec_cfg):
                active_exec_s = _job_dqc_protected_total_s(job, dqc_model, qem_cfg, cutting_cfg)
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
    qa_model: DWaveQAModel | None = None,
    dqc_model: IBMDQCModel | None = None,
    control_runtime: ControlRuntimeModel | None = None,
    compilation_cfg: CompilationConfig | None = None,
    qem_cfg: QEMConfig | None = None,
    cutting_cfg: CircuitCuttingConfig | None = None,
    qec_cfg: QECConfig | None = None,
    arrival_cfg: Any | None = None,
    quality_cfg: Any | None = None,
    planning_cfg: Any | None = None,
    policy: NativePolicyConfig | Mapping[str, object] | None = None,
    classical_model: ClassicalRuntimeModel | None = None,
    stage_model: StageRuntimeModel | None = None,
    host_model: str = "ops",
    sim_seed: int = 0,
) -> list[NativeJobSpec]:
    qa_model = qa_model or DWaveQAModel()
    dqc_model = dqc_model or IBMDQCModel()
    control_runtime = control_runtime or ControlRuntimeModel()
    if policy is not None:
        from .configuration import normalize_policy

        normalize_policy(policy)
    job_locals = [copy.deepcopy(job) for job in jobs]
    normalized_planning = normalize_planning_config(
        planning_cfg,
        jobs=job_locals,
        dqc_model=dqc_model,
    )
    planning_facts_by_job = {
        fact.job_id: fact
        for fact in (
            normalized_planning.manifest.job_facts
            if normalized_planning.manifest is not None
            else ()
        )
    }
    normalized_quality = normalize_quality_config(quality_cfg)
    out: dict[int, NativeJobSpec] = {}
    replica_chooser = ReplicaChooser(graph)
    for output_index, job_local in sorted(
        enumerate(job_locals), key=lambda item: int(item[1].job_id)
    ):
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
                classical_model=classical_model,
                stage_model=stage_model,
                host_model=host_model,
                replica_chooser=replica_chooser,
            )
        )
        quality_job = copy.copy(job_local)
        quality_job.meta = dict(job_local.meta)
        quality_job.dqc_num_circuits = dqc_pub_count
        quality_job.dqc_shots = dqc_shots_per_pub
        quality_contract = _build_quality_load_shedding_contract(
            job=quality_job,
            tasks=tasks,
            quality=normalized_quality,
            qa_model=qa_model,
            control_runtime=control_runtime,
        )
        planning_fact = planning_facts_by_job.get(int(job_local.job_id))
        job_meta = {
            "pipeline": list(job_local.pipeline or STAGES),
            "conversion_mode": "subroutine_aware_stage_lowering",
            "qa_shots": int(job_local.qa_shots),
            "dqc_pub_count": dqc_pub_count,
            "dqc_shots_per_pub": dqc_shots_per_pub,
            "dqc_parameter_bindings_per_pub": int(job_local.dqc_parameter_bindings_per_pub),
            "dqc_observable_groups_per_pub": int(job_local.dqc_observable_groups_per_pub),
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
                "quality": bool(quality_cfg is not None and normalized_quality.enabled),
                "planning": normalized_planning.enabled,
                "arrival": bool(
                    arrival_cfg is not None
                    and normalize_arrival_config(
                        arrival_cfg, type("S", (), {"horizon_s": 0.0})()
                    ).mode
                    != "static"
                ),
            },
            **(
                {"qa_success_p": float(job_local.meta["qa_success_p"])}
                if "qa_success_p" in job_local.meta
                else {}
            ),
            **(
                {
                    "planning_num_circuits": planning_fact.num_circuits,
                    "planning_shots": planning_fact.shots,
                    "planning_circuit_len_us_f64_bits": (planning_fact.circuit_len_us_f64_bits),
                    "planning_per_circuit_overhead_us_f64_bits": (
                        planning_fact.per_circuit_overhead_us_f64_bits
                    ),
                    "planning_per_shot_overhead_us_f64_bits": (
                        planning_fact.per_shot_overhead_us_f64_bits
                    ),
                }
                if planning_fact is not None
                else {}
            ),
        }
        if quality_contract is not None:
            raw = quality_contract.raw_facts
            job_meta.update(raw.source_metadata())
        out[output_index] = NativeJobSpec(
            job_id=int(job_local.job_id),
            arrive_time_s=float(job_local.arrive_time_s),
            workload=str(job_local.workload),
            tasks=tasks,
            meta=job_meta,
            quality_load_shedding=quality_contract,
        )
    return [out[index] for index in range(len(job_locals))]
