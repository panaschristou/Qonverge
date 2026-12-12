"""Normalized simulation, subroutine, and runtime configuration schemas."""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from typing import Any

from .planning import NativePlanningConfig
from .validation import _strict_i64, _strict_real


@dataclass(frozen=True)
class NativeSimConfig:
    horizon_s: float
    seed: int
    dqc_allocation_mode: str
    dqc_partition_count: int
    dqc_partition_qubits: int

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class NativePolicyConfig:
    name: str
    params: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {"name": self.name, "params": dict(self.params)}


@dataclass(frozen=True)
class NativeCompilationConfig:
    enabled: bool = False
    variant: str = "latency_optimized"
    compile_device: str = "CPU"
    per_dqc: bool = False
    cache_enabled: bool = True
    cache_hit_rate: float = 0.65
    cache_hit_factor: float = 0.35
    compile_error_budget: float = 0.0
    max_2q_gate_count: int = 0
    max_depth: int = 0
    target_basis_size: int = 0
    routing_heuristic: str = "sabre"
    approximation_level: float = 0.0
    calibration_change_rate: float = 0.0
    parameter_only_recompile: bool = False
    topology_signature: str = ""
    calibration_signature: str = ""
    structure_signature: str = ""
    output_depth_factor: float = 1.0
    output_2q_gate_factor: float = 1.0
    accelerator_mode: str = "none"
    compile_workers: int = 1

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class NativeQEMConfig:
    enabled: bool = False
    variant: str = "readout_mitigation"
    calibration_device: str = "CPU"
    apply_device: str = "GPU"
    calibrate_once: bool = True
    execution_multiplier: float = 1.0
    sample_overhead: float = 1.0
    variance_overhead: float = 1.0
    bias_reduction: float = 0.0
    target_confidence: float = 0.95
    noise_drift_rate: float = 0.0
    calibration_refresh_s: float = 0.0
    stabilization_overhead_s: float = 0.0
    calibration_failure_rate: float = 0.0
    dynamic_circuit: bool = False
    measurement_channel_factor: float = 1.0
    crosstalk_factor: float = 1.0
    logical_qem: bool = False
    logical_noise_scale: float = 1.0

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class NativeCircuitCuttingConfig:
    enabled: bool = False
    variant: str = "dynamic_cut_selection"
    optimizer_device: str = "CPU"
    reconstruction_device: str = "GPU"
    precompute_once: bool = True
    execution_model: str = "sampled_qpd"
    scheduling_mode: str = "multiplier_only"
    qpd_gamma: float = 0.0
    max_gamma: float = 0.0
    cut_search_timeout_s: float = 0.0
    max_backjumps: int = 0
    gate_lo: bool = False
    wire_lo: bool = False
    distributed_reconstruction: bool = False
    reconstruction_workers: int = 1
    fanin_tree_depth: int = 0
    shuffle_bandwidth_Bps: float = 0.0
    fragment_heterogeneity: float = 0.0
    hardware_max_qubits: int = 0
    hardware_max_depth: int = 0
    fidelity_budget: float = 0.0
    qaoa_sampling_mode: bool = False
    shot_allocation_strategy: str = "uniform"

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class NativeQECConfig:
    enabled: bool = False
    model: str = "full_stage"
    mode: str = "blocking"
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
    backlog_limit: int = 2
    decode_batch_syndromes: int = 1
    decode_scale: float = 1.0
    transfer_scale: float = 1.0
    controller_scale: float = 1.0
    neural_model_load_s: float = 0.0
    decode_reference_syndromes: int = 256
    decode_reference_distance: int = 5
    bp_iterations: int = 20
    neural_model_params_m: float = 5.0
    fluid_reference_active_dqc: int = 1
    fluid_max_rho: float = 0.95
    decoder: str = "mwpm"
    decode_device: str = "GPU"
    compute_mode: str = "shared"
    machine_provider: str = "generic"
    allocation_profile: str = "generic"
    decoder_provider: str = "auto"
    decoder_backend: str = "auto"
    calibration_version: str = "off"
    physical_error: float = 0.001
    calibrated_decode_intercept_s: float = 0.0
    calibrated_decode_distance_exp: float = 0.0
    calibrated_decode_rounds_exp: float = 0.0
    calibrated_decode_batch_exp: float = 0.0
    calibrated_decode_physical_error_exp: float = 0.0
    calibrated_decode_unit_kind: str = ""
    calibrated_decode_source: str = ""
    calibrated_add_neural_model_load: bool = False
    code_family: str = "surface_rotated"
    code_distance: int = 5
    syndrome_bits_per_check: float = 1.0
    feedback_bits_per_data_qubit: float = 1.0
    code_rate: float = 0.0
    hgp_n1: int = 0
    hgp_k1: int = 0
    hgp_n2: int = 0
    hgp_k2: int = 0
    window_rounds: int = 0
    overlap_rounds: int = 0
    commit_delay_rounds: int = 0
    parallel_windows: int = 1
    stream_latency_s: float = 0.0
    feedforward_delay_s: float = 0.0
    decoder_timeout_s: float = 0.0
    logical_error_per_round: float = 0.0
    speculation_accuracy: float = 1.0
    misprediction_penalty_s: float = 0.0
    bp_osd_order: int = 0
    check_weight: int = 0
    variable_degree: int = 0
    syndrome_circuit_depth: int = 0
    ancilla_qubits: int = 0
    loss_detection_rate: float = 0.0
    erasure_conversion_gain: float = 0.0
    code_instances: int = 0
    code_data_qubits: int = 0
    code_checks: int = 0

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class NativeArrivalReplayEntry:
    job_id: int
    arrival_tick: str

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class NativeArrivalConfig:
    mode: str = "static"
    horizon_s: float = 0.0
    rate_per_s: float = 0.0
    mmpp_lambda0: float = 0.02
    mmpp_lambda1: float = 0.20
    mmpp_q01: float = 0.02
    mmpp_q10: float = 0.05
    seed_authority: int | None = None
    stream: int = 0
    job_count_bound: int = 0
    legacy_replay: tuple[NativeArrivalReplayEntry, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class NativeQualityConfig:
    enabled: bool = False
    p1: float = 0.01
    threshold: float = 0.90
    mode: str = "threshold"
    target_confidence: float = 0.90
    reference_threshold: float = 0.90
    reference_multiplier: float = 4.0
    max_relative_amplification: float = 16.0
    size_penalty_alpha: float = 0.35
    time_advantage_factor: float = 1.0
    max_dqc_logical_qubits: int = 64
    max_dqc_shots: int = 1_200
    max_dqc_circuits: int = 128

    def __post_init__(self) -> None:
        if type(self.enabled) is not bool:
            raise TypeError("enabled must be a bool")
        if type(self.mode) is not str:
            raise TypeError("mode must be a string")
        mode = self.mode.strip().lower().replace("-", "_")
        if mode in {"", "early_exit"}:
            mode = "threshold"
        if mode not in {"disabled", "threshold", "sample", "load_shedding"}:
            raise ValueError("mode must be disabled, threshold, sample, or load_shedding")
        object.__setattr__(self, "mode", mode)
        if mode == "disabled":
            object.__setattr__(self, "enabled", False)

        for name in ("p1", "threshold", "reference_threshold"):
            value = _strict_real(name, getattr(self, name))
            if not 0.0 <= value <= 1.0:
                raise ValueError(f"{name} must be in [0, 1]")
            object.__setattr__(self, name, value)
        target = _strict_real("target_confidence", self.target_confidence)
        if mode != "load_shedding" and not 0.0 <= target <= 1.0:
            raise ValueError("target_confidence must be in [0, 1]")
        object.__setattr__(self, "target_confidence", target)
        for name, lower, inclusive in (
            ("reference_multiplier", 1.0, True),
            ("max_relative_amplification", 1.0, True),
            ("size_penalty_alpha", 0.0, True),
            ("time_advantage_factor", 0.0, False),
        ):
            value = _strict_real(name, getattr(self, name))
            if value < lower or (not inclusive and value == lower):
                raise ValueError(f"{name} is out of range")
            object.__setattr__(self, name, value)
        for name in ("max_dqc_logical_qubits", "max_dqc_shots", "max_dqc_circuits"):
            value = _strict_i64(name, getattr(self, name), nonnegative=True)
            if value == 0:
                raise ValueError(f"{name} must be positive")

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class NativeSchedulerConfig:
    execution: str = "microstep"
    parallel_domains: bool = False

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class NativeRuntimeConfig:
    compilation: NativeCompilationConfig = field(default_factory=NativeCompilationConfig)
    qem: NativeQEMConfig = field(default_factory=NativeQEMConfig)
    cutting: NativeCircuitCuttingConfig = field(default_factory=NativeCircuitCuttingConfig)
    qec: NativeQECConfig = field(default_factory=NativeQECConfig)
    arrival: NativeArrivalConfig = field(default_factory=NativeArrivalConfig)
    quality: NativeQualityConfig = field(default_factory=NativeQualityConfig)
    planning: NativePlanningConfig = field(default_factory=NativePlanningConfig)
    scheduler: NativeSchedulerConfig = field(default_factory=NativeSchedulerConfig)

    def to_dict(self) -> dict[str, Any]:
        return {
            "compilation": self.compilation.to_dict(),
            "qem": self.qem.to_dict(),
            "cutting": self.cutting.to_dict(),
            "qec": self.qec.to_dict(),
            "arrival": self.arrival.to_dict(),
            "quality": self.quality.to_dict(),
            "planning": self.planning.to_dict(),
            "scheduler": self.scheduler.to_dict(),
        }
