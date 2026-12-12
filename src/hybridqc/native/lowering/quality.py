"""Quality configuration and exact load-shedding contract lowering."""

from __future__ import annotations

import random
from typing import Any

from hybridqc.hcu.runtime_profiles import ControlRuntimeModel, DWaveQAModel
from hybridqc.modeling.workload import STAGES, JobSpec
from hybridqc.subroutines.quality import (
    BacklogAwareLoadSheddingModel,
    TimeToTargetQualityModel,
    build_quality_load_shedding_facts,
    ensure_job_quality_metadata,
)

from ..schema import (
    NativeQualityConfig,
    NativeQualityLoadSheddingContract,
    NativeQualityLoadSheddingDerivedFacts,
    NativeQualityLoadSheddingRawFacts,
    NativeStageTask,
)
from ..schema.quality import _quality_source_authority


def normalize_quality_config(cfg: Any | None) -> NativeQualityConfig:
    if cfg is None:
        return NativeQualityConfig()
    if isinstance(cfg, NativeQualityConfig):
        return cfg
    if isinstance(cfg, BacklogAwareLoadSheddingModel):
        mode = "load_shedding"
    else:
        mode = getattr(cfg, "mode", "threshold")
    return NativeQualityConfig(
        enabled=getattr(cfg, "enabled", True),
        p1=getattr(cfg, "p1", 0.01),
        threshold=getattr(cfg, "threshold", 0.90),
        mode=mode,
        target_confidence=getattr(cfg, "target_confidence", 0.90),
        reference_threshold=getattr(cfg, "reference_threshold", 0.90),
        reference_multiplier=getattr(cfg, "reference_multiplier", 4.0),
        max_relative_amplification=getattr(cfg, "max_relative_amplification", 16.0),
        size_penalty_alpha=getattr(cfg, "size_penalty_alpha", 0.35),
        time_advantage_factor=getattr(cfg, "time_advantage_factor", 1.0),
        max_dqc_logical_qubits=getattr(cfg, "max_dqc_logical_qubits", 64),
        max_dqc_shots=getattr(cfg, "max_dqc_shots", 1_200),
        max_dqc_circuits=getattr(cfg, "max_dqc_circuits", 128),
    )


def _quality_generated_task(source: NativeStageTask, duration_s: float) -> NativeStageTask:
    values = source.to_dict()
    values["duration_s"] = float(duration_s)
    return NativeStageTask.from_dict(values)


def _build_quality_load_shedding_contract(
    *,
    job: JobSpec,
    tasks: tuple[NativeStageTask, ...],
    quality: NativeQualityConfig,
    qa_model: DWaveQAModel,
    control_runtime: ControlRuntimeModel,
) -> NativeQualityLoadSheddingContract | None:
    if not quality.enabled or quality.mode != "load_shedding":
        return None

    try:
        qa_ordinals, dqc_ordinals, first_probe = _quality_source_authority(tasks)
    except ValueError:
        return None

    if quality.enabled and "qa_success_p" in job.meta:
        qa_success_p = job.meta["qa_success_p"]
        qa_success_p_source = "job_metadata"
        job.meta.setdefault("qa_baseline_shots", job.qa_shots)
    else:
        qa_success_p = ensure_job_quality_metadata(
            job,
            reference_threshold=quality.reference_threshold,
            reference_multiplier=quality.reference_multiplier,
            max_relative_amplification=quality.max_relative_amplification,
            size_penalty_alpha=quality.size_penalty_alpha,
        )
        qa_success_p_source = "calibrated"
    job.meta["qa_success_p"] = qa_success_p
    job.meta["qa_success_p_source"] = qa_success_p_source

    facts = build_quality_load_shedding_facts(
        job,
        qa_success_p=qa_success_p,
        target_confidence=quality.target_confidence,
        reference_threshold=quality.reference_threshold,
        reference_multiplier=quality.reference_multiplier,
        max_relative_amplification=quality.max_relative_amplification,
        size_penalty_alpha=quality.size_penalty_alpha,
        time_advantage_factor=quality.time_advantage_factor,
        max_dqc_logical_qubits=quality.max_dqc_logical_qubits,
        max_dqc_shots=quality.max_dqc_shots,
        max_dqc_circuits=quality.max_dqc_circuits,
        qa_success_p_source=qa_success_p_source,
    )
    raw = NativeQualityLoadSheddingRawFacts(
        **{
            name: getattr(facts, name)
            for name in NativeQualityLoadSheddingRawFacts.__dataclass_fields__
        }
    )
    derived = NativeQualityLoadSheddingDerivedFacts(
        **{
            name: getattr(facts, name)
            for name in NativeQualityLoadSheddingDerivedFacts.__dataclass_fields__
        }
    )
    generated_tasks: tuple[NativeStageTask, ...] = ()
    if derived.extra_reads > 0:
        sources = tuple(tasks[index] for index in qa_ordinals)
        durations = (
            control_runtime.qa_ctrl_program_time_s(qa_model),
            qa_model.exec_time_s(derived.extra_reads),
            control_runtime.qa_ctrl_readout_time_s(qa_model, derived.extra_reads),
            sources[3].duration_s,
        )
        generated_tasks = tuple(
            _quality_generated_task(source, duration)
            for source, duration in zip(sources, durations, strict=True)
        )

    return NativeQualityLoadSheddingContract(
        schema_version=1,
        formula_id="hybridqc.post_qa_load_shedding",
        formula_version=1,
        qa_source_task_ordinals=qa_ordinals,
        dqc_source_task_ordinals=dqc_ordinals,
        first_pending_pre_dqc_probe_ordinal=first_probe,
        generated_tasks=generated_tasks,
        raw_facts=raw,
        derived_facts=derived,
    )


def _should_skip_dqc_via_quality(job: JobSpec, quality_cfg: Any | None) -> bool:
    return _should_skip_dqc_via_quality_with_rng(job, quality_cfg, random.Random(int(job.job_id)))


def _should_skip_dqc_via_quality_with_rng(
    job: JobSpec,
    quality_cfg: Any | None,
    rng: random.Random,
) -> bool:
    cfg = normalize_quality_config(quality_cfg)
    if not cfg.enabled:
        return False
    if "QA" not in tuple(job.pipeline or STAGES) or "DQC" not in tuple(job.pipeline or STAGES):
        return False
    model = TimeToTargetQualityModel(p1=cfg.p1, threshold=cfg.threshold, mode=cfg.mode)
    return bool(model.should_skip_dqc(job, int(job.qa_shots), rng))
