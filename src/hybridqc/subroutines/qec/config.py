"""Typed configuration and stage constants for QEC subroutines."""

from __future__ import annotations

from dataclasses import dataclass

from hybridqc.workloads.spec import Device, Stage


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
    rounds: int = 0
    cycle_s: float = 0.0
    # stage, pub, shot, pub_group. Wire aliases: circuit -> pub, batch -> pub_group.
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
    decoder: str = "mwpm"  # "mwpm", "union_find", "belief_propagation", "bp_osd", "bp_lsd", "belief_find", "neural_rnn", "neural_gnn"
    decode_batch_syndromes: int = 1
    decode_scale: float = 1.0
    transfer_scale: float = 1.0
    controller_scale: float = 1.0
    neural_model_load_s: float = 0.0
    # Explicit base timings and generic scaling are the default.
    machine_provider: str = "generic"
    allocation_profile: str = "generic"
    decoder_provider: str = "auto"
    decoder_backend: str = "auto"
    calibration_version: str = "off"
    physical_error: float = 0.001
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
