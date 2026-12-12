"""Per-job QEC protocol state and stage-transition helpers."""

from __future__ import annotations

import math
from typing import List, Optional, Tuple

from hybridqc.workloads.spec import JobSpec, Stage

from .codes import normalize_code_family
from .config import QECConfig, QEC_STAGES
from .models import normalize_qec_model
from .profiles import normalize_decoder


def qec_next_stage(stage: Stage) -> Optional[Stage]:
    if stage not in QEC_STAGES:
        return None
    idx = QEC_STAGES.index(stage)
    if idx + 1 >= len(QEC_STAGES):
        return None
    return QEC_STAGES[idx + 1]


def normalize_qec_interval_scope(value: str) -> str:
    scope = str(value).strip().lower() or "stage"
    if scope == "circuit":
        return "pub"
    if scope == "batch":
        return "pub_group"
    if scope in {"pub", "shot", "pub_group", "stage"}:
        return scope
    return "stage"


def qec_protected_interval_s(job: JobSpec, total_exec_s: float, cfg: QECConfig) -> float:
    scope = normalize_qec_interval_scope(getattr(cfg, "interval_scope", "stage"))
    circuit_s = max(0.0, float(getattr(job, "dqc_circuit_len_us", 0.0))) * 1e-6
    if scope == "stage":
        return max(0.0, float(total_exec_s))
    if scope in {"pub", "shot"}:
        return circuit_s if circuit_s > 0.0 else max(0.0, float(total_exec_s))
    if scope == "pub_group":
        batch = max(1, int(getattr(cfg, "interval_batch_executions", 1)))
        return (circuit_s * float(batch)) if circuit_s > 0.0 else max(0.0, float(total_exec_s))
    return max(0.0, float(total_exec_s))


def ensure_qec_state(job: JobSpec, total_exec_s: float, cfg: QECConfig) -> None:
    if not cfg.enabled:
        return
    meta = job.meta
    if "qec_total_rounds" in meta:
        return
    rounds = int(cfg.rounds)
    protected_interval_s = qec_protected_interval_s(job, total_exec_s, cfg)
    if rounds <= 0:
        if cfg.cycle_s > 0.0:
            rounds = max(1, int(math.ceil(protected_interval_s / cfg.cycle_s)))
        else:
            rounds = 1
    meta["qec_total_rounds"] = rounds
    meta["qec_round_exec_s"] = protected_interval_s / max(1, rounds)
    meta["qec_interval_scope"] = normalize_qec_interval_scope(
        getattr(cfg, "interval_scope", "stage")
    )
    meta["qec_protected_interval_s"] = protected_interval_s
    meta["qec_rounds_done"] = 0
    meta["qec_pending"] = 0
    meta["qec_wait_round"] = False
    meta["qec_wait_final"] = False
    meta["qec_decoder"] = normalize_decoder(cfg.decoder)
    meta["qec_model"] = normalize_qec_model(cfg.model)
    meta["qec_code_family"] = normalize_code_family(cfg.code_family)
    meta["qec_code_distance"] = max(1, int(cfg.code_distance))
    meta["qec_decode_runs"] = 0
    meta["qec_decode_warm"] = False
    meta["qec_window_rounds"] = max(0, int(cfg.window_rounds))
    meta["qec_overlap_rounds"] = max(0, int(cfg.overlap_rounds))
    meta["qec_commit_delay_rounds"] = max(0, int(cfg.commit_delay_rounds))
    meta["qec_parallel_windows"] = max(1, int(cfg.parallel_windows))
    meta["qec_decode_latency_s"] = max(0.0, float(cfg.stream_latency_s))
    meta["qec_feedforward_delay_s"] = max(0.0, float(cfg.feedforward_delay_s))
    meta["qec_decoder_timeout_s"] = max(0.0, float(cfg.decoder_timeout_s))
    meta["qec_logical_error_per_round"] = max(0.0, float(cfg.logical_error_per_round))
    meta["qec_speculation_accuracy"] = min(1.0, max(0.0, float(cfg.speculation_accuracy)))
    meta["qec_misprediction_penalty_s"] = max(0.0, float(cfg.misprediction_penalty_s))


def handle_after_dqc(job: JobSpec, cfg: QECConfig) -> List[Stage]:
    if not cfg.enabled:
        return []
    meta = job.meta
    meta["qec_rounds_done"] += 1
    meta["qec_pending"] += 1
    enqueue: List[Stage] = ["QEC_READOUT"]

    rounds_done = meta["qec_rounds_done"]
    total_rounds = meta["qec_total_rounds"]

    if rounds_done < total_rounds:
        if cfg.mode == "blocking":
            meta["qec_wait_round"] = True
            return enqueue
        if meta["qec_pending"] > cfg.backlog_limit:
            meta["qec_wait_round"] = True
            return enqueue
        enqueue.append("DQC")
        return enqueue

    meta["qec_wait_final"] = True
    return enqueue


def handle_after_apply(job: JobSpec, cfg: QECConfig) -> Tuple[List[Stage], bool]:
    if not cfg.enabled:
        return [], True
    meta = job.meta
    meta["qec_pending"] = max(0, meta.get("qec_pending", 0) - 1)
    enqueue: List[Stage] = []

    if meta.get("qec_wait_round"):
        if cfg.mode == "blocking":
            if meta["qec_pending"] == 0:
                meta["qec_wait_round"] = False
                enqueue.append("DQC")
        else:
            if meta["qec_pending"] <= cfg.backlog_limit:
                meta["qec_wait_round"] = False
                enqueue.append("DQC")

    advance_pipeline = False
    if meta.get("qec_wait_final") and meta["qec_pending"] == 0:
        meta["qec_wait_final"] = False
        advance_pipeline = True

    return enqueue, advance_pipeline
