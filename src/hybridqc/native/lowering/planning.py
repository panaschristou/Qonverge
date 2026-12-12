"""Canonical planning-manifest lowering and validation."""

from __future__ import annotations

import struct
from collections.abc import Iterable
from dataclasses import replace
from typing import Any

from hybridqc.hcu.runtime_profiles import IBMDQCModel
from hybridqc.modeling.workload import STAGES, JobSpec
from hybridqc.planning.dqc import (
    DEFAULT_DQC_PLANNING_STRATEGY,
    DQCPlanCaps,
    DQCPlanningStrategy,
    dqc_job_plan_facts,
)

from ..schema import NativePlanningConfig, NativePlanningJobFact, NativePlanningManifest


def _f64_bits(value: float) -> str:
    value = float(value)
    if value == 0.0:
        value = 0.0
    return struct.pack(">d", value).hex()


def _dqc_model_authority(dqc_model: IBMDQCModel) -> dict[str, Any]:
    sub = getattr(dqc_model, "subroutines", None)
    return {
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


def _coerce_planning_config(cfg: Any | None) -> NativePlanningConfig:
    if cfg is None:
        return NativePlanningConfig()
    if isinstance(cfg, NativePlanningConfig):
        return cfg
    manifest = getattr(cfg, "manifest", None)
    if isinstance(manifest, dict):
        manifest = NativePlanningManifest.from_dict(manifest)
    return NativePlanningConfig(
        enabled=bool(getattr(cfg, "enabled", True)),
        rule=str(getattr(cfg, "rule", "spt")),
        max_tasks=int(getattr(cfg, "max_tasks", 32)),
        max_total_exec=int(getattr(cfg, "max_total_exec", 2_000_000)),
        max_batch_pred_time_s=float(getattr(cfg, "max_batch_pred_time_s", 6.0)),
        manifest=manifest,
    )


def _planning_source_jobs(jobs: Iterable[JobSpec]) -> list[JobSpec]:
    source_jobs = list(jobs)
    all_job_ids = [int(job.job_id) for job in source_jobs]
    if len(all_job_ids) != len(set(all_job_ids)):
        raise ValueError("duplicate planning job id")
    return sorted(
        (job for job in source_jobs if "DQC" in tuple(job.pipeline or STAGES)),
        key=lambda job: int(job.job_id),
    )


def _planning_job_fact(job: JobSpec, dqc_model: IBMDQCModel) -> NativePlanningJobFact:
    derived = dqc_job_plan_facts(dqc_model, job)
    return NativePlanningJobFact(
        job_id=int(job.job_id),
        num_circuits=derived.num_circuits,
        shots=derived.shots,
        circuit_len_us_f64_bits=_f64_bits(derived.circuit_len_us),
        per_circuit_overhead_us_f64_bits=_f64_bits(derived.per_circuit_overhead_us),
        per_shot_overhead_us_f64_bits=_f64_bits(derived.per_shot_overhead_us),
        execution_count=derived.execution_count,
        predicted_work_s_f64_bits=_f64_bits(derived.predicted_work_s),
    )


def _validate_prepared_planning_manifest(
    manifest: NativePlanningManifest,
    cfg: NativePlanningConfig,
    *,
    jobs: Iterable[JobSpec] | None,
    dqc_model: IBMDQCModel | None,
) -> None:
    if dqc_model is not None and (
        manifest.subjob_overhead_s_f64_bits != _f64_bits(dqc_model.subjob_overhead_s)
        or manifest.rep_delay_us_f64_bits != _f64_bits(dqc_model.rep_delay_us)
    ):
        raise ValueError("planning manifest dqc_model facts disagree with source authority")
    if jobs is None:
        return
    if dqc_model is None:
        raise ValueError("dqc_model is required when validating a planning manifest")

    source_jobs = _planning_source_jobs(jobs)
    source_job_ids = tuple(int(job.job_id) for job in source_jobs)
    if manifest.source_job_ids != source_job_ids:
        raise ValueError("planning manifest disagrees with canonical source jobs: source job ids")
    for job, fact in zip(source_jobs, manifest.job_facts, strict=True):
        if fact != _planning_job_fact(job, dqc_model):
            raise ValueError(
                "planning manifest disagrees with canonical source jobs: per-job facts"
            )


def build_planning_manifest(
    jobs: Iterable[JobSpec],
    dqc_model: IBMDQCModel,
    planning_cfg: Any | None,
    *,
    strategy: DQCPlanningStrategy = DEFAULT_DQC_PLANNING_STRATEGY,
) -> NativePlanningManifest | None:
    cfg = _coerce_planning_config(planning_cfg)
    if not cfg.enabled:
        return None

    dqc_jobs = _planning_source_jobs(jobs)
    facts = [_planning_job_fact(job, dqc_model) for job in dqc_jobs]

    caps = DQCPlanCaps(
        max_tasks=cfg.max_tasks,
        max_total_exec=cfg.max_total_exec,
        max_batch_pred_time_s=cfg.max_batch_pred_time_s,
    )
    batches = strategy.plan_batches(dqc_jobs, dqc_model, caps)
    ordered_batches = strategy.order_batches(
        {int(job.job_id): job for job in dqc_jobs},
        dqc_model,
        batches,
        cfg.rule,
    )
    batch_indices = {
        tuple(int(job_id) for job_id in batch): index for index, batch in enumerate(batches)
    }
    batch_order = tuple(
        batch_indices[tuple(int(job_id) for job_id in batch)] for batch in ordered_batches
    )
    return NativePlanningManifest(
        schema_version=1,
        source_job_ids=tuple(int(job.job_id) for job in dqc_jobs),
        job_facts=tuple(facts),
        batches=tuple(tuple(int(job_id) for job_id in batch) for batch in batches),
        batch_order=batch_order,
        rule=cfg.rule,
        max_tasks=cfg.max_tasks,
        max_total_exec=cfg.max_total_exec,
        max_batch_pred_time_s_f64_bits=_f64_bits(cfg.max_batch_pred_time_s),
        subjob_overhead_s_f64_bits=_f64_bits(dqc_model.subjob_overhead_s),
        rep_delay_us_f64_bits=_f64_bits(dqc_model.rep_delay_us),
    )


def normalize_planning_config(
    cfg: Any | None,
    *,
    jobs: Iterable[JobSpec] | None = None,
    dqc_model: IBMDQCModel | None = None,
    strategy: DQCPlanningStrategy = DEFAULT_DQC_PLANNING_STRATEGY,
) -> NativePlanningConfig:
    normalized = _coerce_planning_config(cfg)
    if not normalized.enabled:
        return normalized
    if normalized.manifest is not None:
        _validate_prepared_planning_manifest(
            normalized.manifest,
            normalized,
            jobs=jobs,
            dqc_model=dqc_model,
        )
        return normalized
    if jobs is None:
        return normalized
    if dqc_model is None:
        raise ValueError("dqc_model is required when preparing a planning manifest")
    return replace(
        normalized,
        manifest=build_planning_manifest(
            jobs,
            dqc_model,
            normalized,
            strategy=strategy,
        ),
    )


def _apply_planning(
    jobs: list[JobSpec],
    _dqc_model: IBMDQCModel,
    _planning_cfg: Any | None,
) -> list[JobSpec]:
    """Preserve source order; the signed manifest owns scheduler planning."""
    return jobs


__all__ = [
    "build_planning_manifest",
    "normalize_planning_config",
]
