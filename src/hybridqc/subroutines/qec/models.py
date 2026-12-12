"""QEC execution-model normalization and model-family predicates."""

from __future__ import annotations

from .config import QECConfig


def normalize_qec_model(model: str) -> str:
    m = model.strip().lower()
    if m not in (
        "full_stage",
        "fluid_precomputed",
        "fluid_dynamic",
        "fluid_stage_queue",
        "fluid_chunked_stage_queue",
        "fluid_chunked_stage_queue_poplog",
        "fluid_chunked_stage_queue_tail",
        "fluid_chunked_stage_queue_poplog_tail",
        "fluid_chunked_stage_queue_lightcap",
        "fluid_shared_resource_slack",
        "fluid_auto_stage_queue",
        "windowed_qec",
        "predictive_windowed_qec",
    ):
        raise ValueError(
            "QEC model must be one of: 'full_stage', 'fluid_precomputed', "
            "'fluid_dynamic', 'fluid_stage_queue', 'fluid_chunked_stage_queue', "
            "'fluid_chunked_stage_queue_poplog', 'fluid_chunked_stage_queue_tail', "
            "'fluid_chunked_stage_queue_poplog_tail', 'fluid_chunked_stage_queue_lightcap', "
            "'fluid_shared_resource_slack', 'fluid_auto_stage_queue', "
            "'windowed_qec', "
            "'predictive_windowed_qec'"
        )
    return m


def normalize_qec_compute_mode(mode: str) -> str:
    m = mode.strip().lower()
    aliases = {
        "shared_classical": "shared",
        "shared_compute": "shared",
        "dedicated_resource": "dedicated",
    }
    m = aliases.get(m, m)
    if m not in ("shared", "dedicated"):
        raise ValueError("QEC compute_mode must be 'shared' or 'dedicated'")
    return m


def qec_uses_full_stage(cfg: QECConfig) -> bool:
    return bool(cfg.enabled) and normalize_qec_model(cfg.model) == "full_stage"


def qec_uses_fluid(cfg: QECConfig) -> bool:
    return bool(cfg.enabled) and normalize_qec_model(cfg.model) in (
        "fluid_precomputed",
        "fluid_dynamic",
        "fluid_stage_queue",
        "fluid_chunked_stage_queue",
        "fluid_chunked_stage_queue_poplog",
        "fluid_chunked_stage_queue_tail",
        "fluid_chunked_stage_queue_poplog_tail",
        "fluid_chunked_stage_queue_lightcap",
        "fluid_shared_resource_slack",
        "fluid_auto_stage_queue",
    )


def qec_uses_dynamic_fluid(cfg: QECConfig) -> bool:
    return bool(cfg.enabled) and normalize_qec_model(cfg.model) == "fluid_dynamic"


def qec_uses_stage_queue_fluid(cfg: QECConfig) -> bool:
    return bool(cfg.enabled) and normalize_qec_model(cfg.model) in (
        "fluid_stage_queue",
        "fluid_chunked_stage_queue",
        "fluid_chunked_stage_queue_poplog",
        "fluid_chunked_stage_queue_tail",
        "fluid_chunked_stage_queue_poplog_tail",
        "fluid_chunked_stage_queue_lightcap",
        "fluid_shared_resource_slack",
        "fluid_auto_stage_queue",
    )


def qec_uses_chunked_stage_queue_fluid(cfg: QECConfig) -> bool:
    return bool(cfg.enabled) and normalize_qec_model(cfg.model) in {
        "fluid_chunked_stage_queue",
        "fluid_chunked_stage_queue_poplog",
        "fluid_chunked_stage_queue_tail",
        "fluid_chunked_stage_queue_poplog_tail",
        "fluid_chunked_stage_queue_lightcap",
        "fluid_shared_resource_slack",
        "fluid_auto_stage_queue",
    }


def qec_uses_shared_resource_slack_fluid(cfg: QECConfig) -> bool:
    return bool(cfg.enabled) and normalize_qec_model(cfg.model) == "fluid_shared_resource_slack"


def qec_uses_auto_stage_queue_fluid(cfg: QECConfig) -> bool:
    return bool(cfg.enabled) and normalize_qec_model(cfg.model) == "fluid_auto_stage_queue"


def qec_stage_queue_retention_variant(cfg: QECConfig) -> str:
    model = normalize_qec_model(cfg.model)
    if model == "fluid_chunked_stage_queue":
        return "light_load_cap"
    if model == "fluid_chunked_stage_queue_poplog":
        return "population_log"
    if model == "fluid_chunked_stage_queue_tail":
        return "tail_boost"
    if model == "fluid_chunked_stage_queue_poplog_tail":
        return "population_log_tail"
    if model == "fluid_chunked_stage_queue_lightcap":
        return "light_load_cap"
    if model == "fluid_shared_resource_slack":
        return "light_load_cap"
    if model == "fluid_auto_stage_queue":
        return "light_load_cap"
    return "saturated"
