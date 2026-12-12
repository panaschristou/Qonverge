"""QEC configuration and state transitions for the graph simulator."""

from __future__ import annotations

import math
from dataclasses import dataclass
from typing import Dict, List, Optional, Tuple

from hybridqc.simulator.workloads.spec import Device, JobSpec, Stage

QEC_STAGES: tuple[Stage, ...] = (
    "QEC_READOUT",
    "QEC_SYNDROME_TX",
    "QEC_DECODE",
    "QEC_FEEDBACK_TX",
    "QEC_CTRL_APPLY",
)

QEC_DRAIN_STAGES: tuple[Stage, ...] = (
    "QEC_SYNDROME_TX",
    "QEC_DECODE",
    "QEC_FEEDBACK_TX",
    "QEC_CTRL_APPLY",
)


@dataclass
class QECConfig:
    enabled: bool = False
    model: str = "full_stage"  # full_stage, fluid_*, windowed_qec, predictive_windowed_qec
    mode: str = "blocking"  # "blocking" or "pipelined"
    full_stage_executor: str = "explicit"  # auto is accepted as explicit
    rounds: int = 0
    cycle_s: float = 0.0
    # stage, pub, shot, pub_group. Legacy aliases: circuit -> pub, batch -> pub_group.
    interval_scope: str = "stage"
    interval_batch_executions: int = 1
    ctrl_readout_s: float = 0.0
    decode_s: float = 0.0
    ctrl_apply_s: float = 0.0
    syndrome_bytes: int = 0
    feedback_bytes: int = 0
    decode_device: Device = "GPU"  # "CPU", "GPU", "DQC_CTRL", or "QEC_DEDICATED"
    compute_mode: str = "shared"  # "shared" or "dedicated"
    backlog_limit: int = 2
    decoder: str = "mwpm"  # "mwpm", "union_find", "belief_propagation", "neural_rnn", "neural_gnn"
    decode_batch_syndromes: int = 1
    decode_scale: float = 1.0
    neural_model_load_s: float = 0.0
    fluid_reference_active_dqc: int = 1
    fluid_max_rho: float = 0.95

    # Code model
    code_family: str = "surface_rotated"
    code_distance: int = 5
    # Number of independent code instances in a job.
    # 0 => auto:
    # - surface/toric/color: one instance per logical qubit
    # - qLDPC families: one instance per job
    code_instances: int = 0
    code_data_qubits: int = 0
    code_checks: int = 0
    # Derived payload model (used when syndrome_bytes/feedback_bytes are 0):
    # payload_bytes = ceil((bits_per_symbol * symbol_count) / 8).
    syndrome_bits_per_check: float = 1.0
    feedback_bits_per_data_qubit: float = 1.0
    code_rate: float = 0.0
    hgp_n1: int = 0
    hgp_k1: int = 0
    hgp_n2: int = 0
    hgp_k2: int = 0

    # Decoder scaling controls
    decode_reference_syndromes: int = 256
    decode_reference_distance: int = 5
    bp_iterations: int = 20
    neural_model_params_m: float = 5.0

    # Windowed / streaming decoder controls
    window_rounds: int = 0
    overlap_rounds: int = 0
    commit_delay_rounds: int = 0
    parallel_windows: int = 1
    stream_latency_s: float = 0.0
    feedforward_delay_s: float = 0.0
    decoder_timeout_s: float = 0.0
    logical_error_per_round: float = 0.0

    # Predictive/speculative window controls
    speculation_accuracy: float = 1.0
    misprediction_penalty_s: float = 0.0

    # qLDPC / post-processing controls
    bp_osd_order: int = 0
    check_weight: int = 0
    variable_degree: int = 0
    syndrome_circuit_depth: int = 0
    ancilla_qubits: int = 0

    # Loss/erasure-aware controls
    loss_detection_rate: float = 0.0
    erasure_conversion_gain: float = 0.0


@dataclass(frozen=True)
class QECDecoderProfile:
    decode_factor: float
    fixed_overhead_s: float
    default_decode_device: Device
    size_exponent_surface: float
    size_exponent_qldpc: float
    distance_exponent_surface: float
    distance_exponent_qldpc: float
    bp_iter_ref: int = 20
    bp_iter_alpha: float = 0.0
    neural_param_ref_m: float = 5.0
    neural_param_exponent: float = 0.0
    neural: bool = False
    streaming: bool = False
    window_parallel_alpha: float = 0.0
    postprocess_alpha: float = 0.0


@dataclass(frozen=True)
class QECCodeStats:
    family: str
    distance: int
    data_qubits: int
    checks: int


_DECODER_PROFILES: Dict[str, QECDecoderProfile] = {
    # Relative factors track literature trends:
    # - union-find ~ near-linear and faster than MWPM on surface-code graphs
    # - MWPM strongest baseline accuracy, usually higher runtime
    # - BP/OSD higher iterative overhead for many qLDPC instances
    # - neural decoders can pay model-load/inference overheads
    "mwpm": QECDecoderProfile(
        decode_factor=1.00,
        fixed_overhead_s=0.0,
        default_decode_device="CPU",
        size_exponent_surface=1.50,
        size_exponent_qldpc=1.70,
        distance_exponent_surface=1.0,
        distance_exponent_qldpc=0.9,
    ),
    "union_find": QECDecoderProfile(
        decode_factor=0.60,
        fixed_overhead_s=0.0,
        default_decode_device="CPU",
        size_exponent_surface=1.05,
        size_exponent_qldpc=1.20,
        distance_exponent_surface=0.8,
        distance_exponent_qldpc=0.8,
    ),
    "belief_propagation": QECDecoderProfile(
        decode_factor=1.30,
        fixed_overhead_s=0.0,
        default_decode_device="CPU",
        size_exponent_surface=1.10,
        size_exponent_qldpc=1.05,
        distance_exponent_surface=0.7,
        distance_exponent_qldpc=0.7,
        bp_iter_ref=20,
        bp_iter_alpha=0.03,
    ),
    "bp_lsd": QECDecoderProfile(
        decode_factor=0.95,
        fixed_overhead_s=0.0,
        default_decode_device="CPU",
        size_exponent_surface=1.05,
        size_exponent_qldpc=0.95,
        distance_exponent_surface=0.6,
        distance_exponent_qldpc=0.5,
        bp_iter_ref=20,
        bp_iter_alpha=0.025,
        postprocess_alpha=0.10,
    ),
    "bp_otf": QECDecoderProfile(
        decode_factor=0.85,
        fixed_overhead_s=0.0,
        default_decode_device="CPU",
        size_exponent_surface=1.00,
        size_exponent_qldpc=0.90,
        distance_exponent_surface=0.5,
        distance_exponent_qldpc=0.45,
        bp_iter_ref=20,
        bp_iter_alpha=0.020,
        postprocess_alpha=0.06,
    ),
    "bp_sf": QECDecoderProfile(
        decode_factor=0.75,
        fixed_overhead_s=0.0,
        default_decode_device="CPU",
        size_exponent_surface=1.00,
        size_exponent_qldpc=0.85,
        distance_exponent_surface=0.5,
        distance_exponent_qldpc=0.40,
        bp_iter_ref=20,
        bp_iter_alpha=0.018,
        postprocess_alpha=0.04,
    ),
    "sparse_blossom_streaming": QECDecoderProfile(
        decode_factor=0.55,
        fixed_overhead_s=1e-6,
        default_decode_device="CPU",
        size_exponent_surface=1.05,
        size_exponent_qldpc=1.35,
        distance_exponent_surface=0.65,
        distance_exponent_qldpc=0.75,
        streaming=True,
        window_parallel_alpha=0.65,
    ),
    "neural_rnn": QECDecoderProfile(
        decode_factor=6.00,
        fixed_overhead_s=10e-6,
        default_decode_device="GPU",
        size_exponent_surface=1.00,
        size_exponent_qldpc=1.10,
        distance_exponent_surface=0.7,
        distance_exponent_qldpc=0.7,
        neural_param_ref_m=5.0,
        neural_param_exponent=0.20,
        neural=True,
    ),
    "neural_gnn": QECDecoderProfile(
        decode_factor=8.00,
        fixed_overhead_s=12e-6,
        default_decode_device="GPU",
        size_exponent_surface=1.10,
        size_exponent_qldpc=1.15,
        distance_exponent_surface=0.8,
        distance_exponent_qldpc=0.8,
        neural_param_ref_m=5.0,
        neural_param_exponent=0.25,
        neural=True,
    ),
}


def normalize_decoder(decoder: str) -> str:
    d = decoder.strip().lower()
    if d not in _DECODER_PROFILES:
        raise ValueError(f"Unsupported QEC decoder '{decoder}'")
    return d


def decoder_profile(decoder: str) -> QECDecoderProfile:
    return _DECODER_PROFILES[normalize_decoder(decoder)]


def normalize_qec_model(model: str) -> str:
    m = model.strip().lower()
    if m not in (
        "full_stage",
        "fluid_precomputed",
        "fluid_dynamic",
        "windowed_qec",
        "predictive_windowed_qec",
    ):
        raise ValueError(
            "QEC model must be one of: 'full_stage', 'fluid_precomputed', "
            "'fluid_dynamic', 'windowed_qec', 'predictive_windowed_qec'"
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


def normalize_code_family(family: str) -> str:
    f = family.strip().lower()
    aliases = {
        "surface": "surface_rotated",
        "surface_code": "surface_rotated",
        "rotated_surface": "surface_rotated",
        "planar_surface": "surface_unrotated",
        "toric": "toric_surface",
        "ldpc": "qldpc_generic",
        "qldpc": "qldpc_generic",
        "hgp": "qldpc_hgp",
        "color": "color_code",
    }
    f = aliases.get(f, f)
    allowed = (
        "surface_rotated",
        "surface_unrotated",
        "toric_surface",
        "qldpc_hgp",
        "qldpc_generic",
        "color_code",
    )
    if f not in allowed:
        raise ValueError(f"Unsupported QEC code family '{family}'")
    return f


def qec_uses_full_stage(cfg: QECConfig) -> bool:
    return bool(cfg.enabled) and normalize_qec_model(cfg.model) == "full_stage"


def qec_uses_fluid(cfg: QECConfig) -> bool:
    return bool(cfg.enabled) and normalize_qec_model(cfg.model) in ("fluid_precomputed", "fluid_dynamic")


def qec_uses_dynamic_fluid(cfg: QECConfig) -> bool:
    return bool(cfg.enabled) and normalize_qec_model(cfg.model) == "fluid_dynamic"


def qec_next_stage(stage: Stage) -> Optional[Stage]:
    if stage not in QEC_STAGES:
        return None
    idx = QEC_STAGES.index(stage)
    if idx + 1 >= len(QEC_STAGES):
        return None
    return QEC_STAGES[idx + 1]


def qec_code_stats(job: JobSpec, cfg: QECConfig) -> QECCodeStats:
    family = normalize_code_family(cfg.code_family)
    d = max(1, int(cfg.code_distance))
    logical_q = max(1, int(job.dqc_logical_qubits))

    if cfg.code_instances > 0:
        instances = int(cfg.code_instances)
    elif family in ("surface_rotated", "surface_unrotated", "toric_surface", "color_code"):
        instances = logical_q
    else:
        instances = 1

    if cfg.code_data_qubits > 0:
        data = int(cfg.code_data_qubits)
    elif family == "surface_rotated":
        data = (d * d) * instances
    elif family == "surface_unrotated":
        data = (d * d + (d - 1) * (d - 1)) * instances
    elif family == "toric_surface":
        data = (2 * d * d) * instances
    elif family == "qldpc_hgp":
        n1 = int(cfg.hgp_n1)
        k1 = int(cfg.hgp_k1)
        n2 = int(cfg.hgp_n2)
        k2 = int(cfg.hgp_k2)
        if n1 > 0 and n2 > 0 and 0 <= k1 <= n1 and 0 <= k2 <= n2:
            m1 = n1 - k1
            m2 = n2 - k2
            data = n1 * n2 + m1 * m2
        else:
            data = max(d * d, logical_q * 8)
    elif family == "qldpc_generic":
        data = max(d * d, logical_q * 8)
    else:  # color_code
        data = max(1, int(round(1.5 * d * d))) * instances

    if cfg.code_checks > 0:
        checks = int(cfg.code_checks)
    elif family == "surface_rotated":
        checks = (d * d - 1) * instances
    elif family == "surface_unrotated":
        checks = (2 * d * (d - 1)) * instances
    elif family == "toric_surface":
        checks = (2 * d * d) * instances
    elif family == "qldpc_hgp":
        n1 = int(cfg.hgp_n1)
        k1 = int(cfg.hgp_k1)
        n2 = int(cfg.hgp_n2)
        k2 = int(cfg.hgp_k2)
        if n1 > 0 and n2 > 0 and 0 <= k1 <= n1 and 0 <= k2 <= n2:
            m1 = n1 - k1
            m2 = n2 - k2
            checks = m1 * n2 + n1 * m2
        else:
            rate = float(cfg.code_rate) if cfg.code_rate > 0.0 else 0.10
            checks = max(1, int(round((1.0 - rate) * data)))
    elif family == "qldpc_generic":
        rate = float(cfg.code_rate) if cfg.code_rate > 0.0 else 0.10
        checks = max(1, int(round((1.0 - rate) * data)))
    else:
        rate = float(cfg.code_rate) if cfg.code_rate > 0.0 else 0.25
        checks = max(1, int(round((1.0 - rate) * data)))

    return QECCodeStats(family=family, distance=d, data_qubits=max(1, data), checks=max(1, checks))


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


def qec_decode_time_s(
    job: JobSpec,
    cfg: QECConfig,
    base_decode_s: float,
    *,
    track_state: bool = True,
) -> float:
    if not cfg.enabled:
        return base_decode_s
    prof = decoder_profile(cfg.decoder)
    stats = qec_code_stats(job, cfg)
    ref_syn = max(1, int(cfg.decode_reference_syndromes))
    ref_d = max(1, int(cfg.decode_reference_distance))
    syn_count = max(1, stats.checks)
    size_ratio = float(syn_count) / float(ref_syn)
    dist_ratio = float(stats.distance) / float(ref_d)

    if stats.family.startswith("qldpc"):
        size_exp = prof.size_exponent_qldpc
        dist_exp = prof.distance_exponent_qldpc
    else:
        size_exp = prof.size_exponent_surface
        dist_exp = prof.distance_exponent_surface

    size_scale = max(1e-9, size_ratio) ** max(0.0, size_exp)
    dist_scale = max(1e-9, dist_ratio) ** max(0.0, dist_exp)
    batch = max(1, int(cfg.decode_batch_syndromes))
    batch_factor = max(0.2, min(1.0, 1.0 / (batch ** 0.5)))
    scale = max(0.0, float(cfg.decode_scale))

    iter_scale = 1.0
    if normalize_decoder(cfg.decoder) in ("belief_propagation", "bp_lsd", "bp_otf", "bp_sf"):
        extra_iters = max(0, int(cfg.bp_iterations) - int(prof.bp_iter_ref))
        iter_scale += prof.bp_iter_alpha * float(extra_iters)
        iter_scale += prof.postprocess_alpha * max(0, int(cfg.bp_osd_order))

    if cfg.check_weight > 0 and stats.family.startswith("qldpc"):
        iter_scale *= max(0.25, float(cfg.check_weight) / 6.0)
    if cfg.variable_degree > 0 and stats.family.startswith("qldpc"):
        iter_scale *= max(0.25, float(cfg.variable_degree) / 4.0)

    neural_scale = 1.0
    if prof.neural:
        ref_params = max(1e-6, float(prof.neural_param_ref_m))
        neural_ratio = max(1e-6, float(cfg.neural_model_params_m)) / ref_params
        neural_scale = neural_ratio ** max(0.0, float(prof.neural_param_exponent))

    window_scale = 1.0
    model = normalize_qec_model(cfg.model)
    if model in ("windowed_qec", "predictive_windowed_qec") or prof.streaming:
        window_rounds = max(1, int(cfg.window_rounds) or stats.distance)
        overlap = min(max(0, int(cfg.overlap_rounds)), max(0, window_rounds - 1))
        effective_window = max(1, window_rounds - overlap)
        window_scale *= (float(effective_window) / float(max(1, stats.distance))) ** 0.5
        parallel = max(1, int(cfg.parallel_windows))
        if prof.window_parallel_alpha > 0.0:
            window_scale /= parallel ** prof.window_parallel_alpha
        if model == "predictive_windowed_qec":
            miss = 1.0 - min(1.0, max(0.0, float(cfg.speculation_accuracy)))
            window_scale *= 1.0 + miss

    decode = (
        base_decode_s
        * prof.decode_factor
        * size_scale
        * dist_scale
        * iter_scale
        * neural_scale
        * batch_factor
        * window_scale
        * scale
        + prof.fixed_overhead_s
    )

    if model in ("windowed_qec", "predictive_windowed_qec") or prof.streaming:
        decode += max(0.0, float(cfg.stream_latency_s))
        decode += max(0.0, float(cfg.feedforward_delay_s))
    if model == "predictive_windowed_qec":
        miss = 1.0 - min(1.0, max(0.0, float(cfg.speculation_accuracy)))
        decode += miss * max(0.0, float(cfg.misprediction_penalty_s))
    if cfg.decoder_timeout_s > 0.0:
        decode = min(decode, float(cfg.decoder_timeout_s))

    if prof.neural and not bool(job.meta.get("qec_decode_warm", False)):
        decode += max(0.0, float(cfg.neural_model_load_s))
        if track_state:
            job.meta["qec_decode_warm"] = True
    if track_state:
        job.meta["qec_decode_runs"] = int(job.meta.get("qec_decode_runs", 0)) + 1
    return decode


def qec_syndrome_bytes(job: JobSpec, cfg: QECConfig) -> int:
    if cfg.syndrome_bytes > 0:
        return int(cfg.syndrome_bytes)
    stats = qec_code_stats(job, cfg)
    bits = max(0.0, float(cfg.syndrome_bits_per_check)) * float(stats.checks)
    return max(0, int((bits + 7.0) // 8.0))


def qec_feedback_bytes(job: JobSpec, cfg: QECConfig) -> int:
    if cfg.feedback_bytes > 0:
        return int(cfg.feedback_bytes)
    stats = qec_code_stats(job, cfg)
    bits = max(0.0, float(cfg.feedback_bits_per_data_qubit)) * float(stats.data_qubits)
    return max(0, int((bits + 7.0) // 8.0))


def validate_qec_config(cfg: QECConfig) -> None:
    normalize_decoder(cfg.decoder)
    normalize_qec_model(cfg.model)
    normalize_qec_compute_mode(cfg.compute_mode)
    normalize_code_family(cfg.code_family)
    if cfg.mode not in ("blocking", "pipelined"):
        raise ValueError("QEC mode must be 'blocking' or 'pipelined'")
    executor = str(cfg.full_stage_executor).strip().lower()
    if executor not in ("auto", "explicit"):
        raise ValueError("QEC full_stage_executor must be auto or explicit")
    if cfg.backlog_limit < 0:
        raise ValueError("QEC backlog_limit must be >= 0")
    if cfg.decode_batch_syndromes <= 0:
        raise ValueError("QEC decode_batch_syndromes must be >= 1")
    if cfg.decode_scale < 0.0:
        raise ValueError("QEC decode_scale must be >= 0")
    if cfg.syndrome_bytes < 0 or cfg.feedback_bytes < 0:
        raise ValueError("QEC payload sizes must be >= 0")
    if cfg.fluid_reference_active_dqc <= 0:
        raise ValueError("QEC fluid_reference_active_dqc must be >= 1")
    if cfg.fluid_max_rho <= 0.0 or cfg.fluid_max_rho >= 1.0:
        raise ValueError("QEC fluid_max_rho must be in (0, 1)")
    if cfg.code_distance <= 0:
        raise ValueError("QEC code_distance must be >= 1")
    if cfg.code_data_qubits < 0 or cfg.code_checks < 0:
        raise ValueError("QEC code_data_qubits and code_checks must be >= 0")
    if cfg.code_instances < 0:
        raise ValueError("QEC code_instances must be >= 0")
    if cfg.code_rate < 0.0 or cfg.code_rate >= 1.0:
        raise ValueError("QEC code_rate must be in [0, 1)")
    if cfg.syndrome_bits_per_check < 0.0 or cfg.feedback_bits_per_data_qubit < 0.0:
        raise ValueError("QEC payload bit-density factors must be >= 0")
    if cfg.decode_reference_syndromes <= 0:
        raise ValueError("QEC decode_reference_syndromes must be >= 1")
    if cfg.decode_reference_distance <= 0:
        raise ValueError("QEC decode_reference_distance must be >= 1")
    if cfg.bp_iterations <= 0:
        raise ValueError("QEC bp_iterations must be >= 1")
    if cfg.neural_model_params_m <= 0.0:
        raise ValueError("QEC neural_model_params_m must be > 0")
    if cfg.hgp_n1 < 0 or cfg.hgp_n2 < 0 or cfg.hgp_k1 < 0 or cfg.hgp_k2 < 0:
        raise ValueError("QEC HGP parameters must be >= 0")
    if cfg.window_rounds < 0 or cfg.overlap_rounds < 0 or cfg.commit_delay_rounds < 0:
        raise ValueError("QEC window/overlap/commit round counts must be >= 0")
    if cfg.window_rounds > 0 and cfg.overlap_rounds >= cfg.window_rounds:
        raise ValueError("QEC overlap_rounds must be smaller than window_rounds")
    if cfg.parallel_windows <= 0:
        raise ValueError("QEC parallel_windows must be >= 1")
    if cfg.stream_latency_s < 0.0 or cfg.feedforward_delay_s < 0.0:
        raise ValueError("QEC stream/feedforward latencies must be >= 0")
    if cfg.decoder_timeout_s < 0.0:
        raise ValueError("QEC decoder_timeout_s must be >= 0")
    if cfg.logical_error_per_round < 0.0:
        raise ValueError("QEC logical_error_per_round must be >= 0")
    if not 0.0 <= cfg.speculation_accuracy <= 1.0:
        raise ValueError("QEC speculation_accuracy must be in [0, 1]")
    if cfg.misprediction_penalty_s < 0.0:
        raise ValueError("QEC misprediction_penalty_s must be >= 0")
    if cfg.bp_osd_order < 0:
        raise ValueError("QEC bp_osd_order must be >= 0")
    if cfg.check_weight < 0 or cfg.variable_degree < 0:
        raise ValueError("QEC check_weight and variable_degree must be >= 0")
    if cfg.syndrome_circuit_depth < 0 or cfg.ancilla_qubits < 0:
        raise ValueError("QEC syndrome_circuit_depth and ancilla_qubits must be >= 0")
    if cfg.loss_detection_rate < 0.0 or cfg.erasure_conversion_gain < 0.0:
        raise ValueError("QEC loss/erasure controls must be >= 0")


__all__ = [
    "QECCodeStats",
    "QECConfig",
    "QECDecoderProfile",
    "QEC_DRAIN_STAGES",
    "QEC_STAGES",
    "decoder_profile",
    "ensure_qec_state",
    "handle_after_apply",
    "handle_after_dqc",
    "normalize_code_family",
    "normalize_decoder",
    "normalize_qec_compute_mode",
    "normalize_qec_model",
    "qec_code_stats",
    "qec_uses_dynamic_fluid",
    "qec_uses_fluid",
    "qec_uses_full_stage",
    "qec_decode_time_s",
    "qec_feedback_bytes",
    "qec_next_stage",
    "qec_syndrome_bytes",
    "validate_qec_config",
]
