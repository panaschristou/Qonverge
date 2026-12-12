"""Decoder runtime estimation for calibrated and generic QEC models."""

from __future__ import annotations

from hybridqc.workloads.spec import JobSpec

from .calibration import qec_calibrated_decode_estimate
from .codes import qec_code_stats
from .config import QECConfig
from .models import normalize_qec_model
from .profiles import decoder_profile, normalize_decoder


def qec_decode_time_s(
    job: JobSpec,
    cfg: QECConfig,
    base_decode_s: float,
    *,
    track_state: bool = True,
) -> float:
    if not cfg.enabled:
        return base_decode_s
    calibrated = qec_calibrated_decode_estimate(job, cfg, track_state=track_state)
    if calibrated is not None:
        return calibrated.total_s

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
    if normalize_decoder(cfg.decoder) in ("belief_propagation", "bp_osd", "bp_lsd", "belief_find", "bp_otf", "bp_sf"):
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
