"""Validation for user-facing QEC configuration."""

from __future__ import annotations

from .codes import normalize_code_family
from .config import QECConfig
from .models import normalize_qec_compute_mode, normalize_qec_model
from .profiles import normalize_decoder


def validate_qec_config(cfg: QECConfig) -> None:
    normalize_decoder(cfg.decoder)
    normalize_qec_model(cfg.model)
    normalize_qec_compute_mode(cfg.compute_mode)
    normalize_code_family(cfg.code_family)
    if cfg.mode not in ("blocking", "pipelined"):
        raise ValueError("QEC mode must be 'blocking' or 'pipelined'")
    if cfg.backlog_limit < 0:
        raise ValueError("QEC backlog_limit must be >= 0")
    if cfg.decode_batch_syndromes <= 0:
        raise ValueError("QEC decode_batch_syndromes must be >= 1")
    if cfg.decode_scale < 0.0:
        raise ValueError("QEC decode_scale must be >= 0")
    if cfg.transfer_scale < 0.0:
        raise ValueError("QEC transfer_scale must be >= 0")
    if cfg.controller_scale < 0.0:
        raise ValueError("QEC controller_scale must be >= 0")
    if cfg.physical_error < 0.0 or cfg.physical_error >= 1.0:
        raise ValueError("QEC physical_error must be in [0, 1)")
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
