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


@dataclass(frozen=True)
class QECCalibrationKey:
    machine_provider: str
    allocation_profile: str
    code_family: str
    decoder: str
    decoder_provider: str
    decoder_backend: str
    device: str


@dataclass(frozen=True)
class QECPowerLawCalibration:
    intercept_s: float
    distance_exp: float = 0.0
    rounds_exp: float = 0.0
    batch_exp: float = 0.0
    physical_error_exp: float = 0.0
    unit_kind: str = "decode"
    source: str = "user"
    calibration_version: str = "custom"
    add_neural_model_load: bool = False

    def estimate_s(self, *, distance: int, rounds: int, batch_size: int, physical_error: float) -> float:
        p = min(max(float(physical_error), 1.0e-12), 1.0 - 1.0e-12)
        return (
            float(self.intercept_s)
            * (float(max(1, distance)) ** float(self.distance_exp))
            * (float(max(1, rounds)) ** float(self.rounds_exp))
            * (float(max(1, batch_size)) ** float(self.batch_exp))
            * (p ** float(self.physical_error_exp))
        )


@dataclass(frozen=True)
class QECDecoderRuntimeEstimate:
    total_s: float
    calibrated_decode_s: float
    unit_kind: str
    source: str
    calibration_version: str
    neural_model_load_s: float = 0.0


@dataclass(frozen=True)
class QECAllocationProfile:
    machine_provider: str
    allocation_profile: str
    system: str
    node_type: str
    allocation_mode: str
    cpu_model: str
    gpu_model: str
    allocated_gpus: int
    allocated_slurm_cpus: int
    allocated_physical_cores: int
    allocated_memory_gib: int
    gpu_memory_gb: int
    driver_family: str
    cuda_family: str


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
    "bp_osd": QECDecoderProfile(
        decode_factor=1.45,
        fixed_overhead_s=0.0,
        default_decode_device="CPU",
        size_exponent_surface=1.15,
        size_exponent_qldpc=1.10,
        distance_exponent_surface=0.75,
        distance_exponent_qldpc=0.75,
        bp_iter_ref=20,
        bp_iter_alpha=0.03,
        postprocess_alpha=0.18,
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
    "belief_find": QECDecoderProfile(
        decode_factor=0.90,
        fixed_overhead_s=0.0,
        default_decode_device="CPU",
        size_exponent_surface=1.05,
        size_exponent_qldpc=0.98,
        distance_exponent_surface=0.65,
        distance_exponent_qldpc=0.55,
        bp_iter_ref=20,
        bp_iter_alpha=0.022,
        postprocess_alpha=0.08,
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
    "neural_ising": QECDecoderProfile(
        decode_factor=7.00,
        fixed_overhead_s=12e-6,
        default_decode_device="GPU",
        size_exponent_surface=1.00,
        size_exponent_qldpc=1.10,
        distance_exponent_surface=0.7,
        distance_exponent_qldpc=0.7,
        neural_param_ref_m=0.912772,
        neural_param_exponent=0.20,
        neural=True,
    ),
    "sparse_blossom": QECDecoderProfile(
        decode_factor=0.95,
        fixed_overhead_s=0.0,
        default_decode_device="CPU",
        size_exponent_surface=1.45,
        size_exponent_qldpc=1.65,
        distance_exponent_surface=0.9,
        distance_exponent_qldpc=0.8,
    ),
    "fusion_blossom": QECDecoderProfile(
        decode_factor=1.20,
        fixed_overhead_s=0.0,
        default_decode_device="CPU",
        size_exponent_surface=1.55,
        size_exponent_qldpc=1.70,
        distance_exponent_surface=1.0,
        distance_exponent_qldpc=0.9,
    ),
    "fusion_blossom_windowed": QECDecoderProfile(
        decode_factor=0.85,
        fixed_overhead_s=1e-6,
        default_decode_device="CPU",
        size_exponent_surface=1.20,
        size_exponent_qldpc=1.50,
        distance_exponent_surface=0.7,
        distance_exponent_qldpc=0.75,
        streaming=True,
        window_parallel_alpha=0.45,
    ),
    "fusion_blossom_official_streaming": QECDecoderProfile(
        decode_factor=0.80,
        fixed_overhead_s=1e-6,
        default_decode_device="CPU",
        size_exponent_surface=1.20,
        size_exponent_qldpc=1.50,
        distance_exponent_surface=0.7,
        distance_exponent_qldpc=0.75,
        streaming=True,
        window_parallel_alpha=0.60,
    ),
    "parallel_window_fusion_blossom": QECDecoderProfile(
        decode_factor=0.70,
        fixed_overhead_s=1e-6,
        default_decode_device="CPU",
        size_exponent_surface=1.10,
        size_exponent_qldpc=1.45,
        distance_exponent_surface=0.65,
        distance_exponent_qldpc=0.75,
        streaming=True,
        window_parallel_alpha=0.65,
    ),
    "parallel_window_pymatching": QECDecoderProfile(
        decode_factor=0.72,
        fixed_overhead_s=1e-6,
        default_decode_device="CPU",
        size_exponent_surface=1.10,
        size_exponent_qldpc=1.45,
        distance_exponent_surface=0.65,
        distance_exponent_qldpc=0.75,
        streaming=True,
        window_parallel_alpha=0.65,
    ),
    "qecsim_toric_mwpm": QECDecoderProfile(
        decode_factor=1.30,
        fixed_overhead_s=0.0,
        default_decode_device="CPU",
        size_exponent_surface=1.50,
        size_exponent_qldpc=1.70,
        distance_exponent_surface=1.0,
        distance_exponent_qldpc=0.9,
    ),
    "qecsim_toric_stim_mpp_mwpm": QECDecoderProfile(
        decode_factor=1.15,
        fixed_overhead_s=0.0,
        default_decode_device="CPU",
        size_exponent_surface=1.50,
        size_exponent_qldpc=1.70,
        distance_exponent_surface=1.0,
        distance_exponent_qldpc=0.9,
    ),
    "qecsim_toric_stim_gate_mwpm": QECDecoderProfile(
        decode_factor=1.25,
        fixed_overhead_s=0.0,
        default_decode_device="CPU",
        size_exponent_surface=1.55,
        size_exponent_qldpc=1.70,
        distance_exponent_surface=1.0,
        distance_exponent_qldpc=0.9,
    ),
    "qecsim_color_mps": QECDecoderProfile(
        decode_factor=3.00,
        fixed_overhead_s=0.0,
        default_decode_device="CPU",
        size_exponent_surface=2.00,
        size_exponent_qldpc=2.00,
        distance_exponent_surface=2.0,
        distance_exponent_qldpc=2.0,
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


def _norm_calibration_field(value: object) -> str:
    return str(value or "").strip().lower().replace("-", "_").replace(" ", "_")


_QEC_ALLOCATION_PROFILES: Dict[Tuple[str, str], QECAllocationProfile] = {}
_CALIBRATED_DECODER_MODELS: Dict[QECCalibrationKey, QECPowerLawCalibration] = {}


def qec_allocation_profile(
    machine_provider: str,
    allocation_profile: str,
) -> Optional[QECAllocationProfile]:
    key = (
        _norm_calibration_field(machine_provider),
        _norm_calibration_field(allocation_profile),
    )
    return _QEC_ALLOCATION_PROFILES.get(key)


def _resolve_qec_calibration(
    cfg: QECConfig,
    *,
    code_family: Optional[str] = None,
    decoder: Optional[str] = None,
) -> Optional[Tuple[QECCalibrationKey, QECPowerLawCalibration]]:
    """Use generic timings unless the caller selects a known profile."""
    generic = {"", "generic", "theoretical", "fallback", "off", "none", "disabled", "auto", "default"}
    version = _norm_calibration_field(cfg.calibration_version)
    selectors = tuple(_norm_calibration_field(value) for value in (
        cfg.machine_provider, cfg.allocation_profile, cfg.decoder_provider, cfg.decoder_backend,
    ))
    if version in generic and all(value in generic for value in selectors):
        return None
    machine, allocation, provider, backend = selectors
    key = QECCalibrationKey(
        machine, allocation, code_family or normalize_code_family(cfg.code_family),
        decoder or normalize_decoder(cfg.decoder), provider, backend,
        _norm_calibration_field(cfg.decode_device),
    )
    model = _CALIBRATED_DECODER_MODELS.get(key)
    if model is None or version != _norm_calibration_field(model.calibration_version):
        raise ValueError(
            "Requested decoder timing profile is unavailable. "
            "Use generic selectors and supply decode_s for explicit timing."
        )
    return key, model


def qec_calibrated_model(
    cfg: QECConfig,
    *,
    code_family: Optional[str] = None,
    decoder: Optional[str] = None,
) -> Optional[QECPowerLawCalibration]:
    resolved = _resolve_qec_calibration(cfg, code_family=code_family, decoder=decoder)
    return None if resolved is None else resolved[1]


def qec_calibrated_decode_estimate(
    job: JobSpec,
    cfg: QECConfig,
    *,
    track_state: bool = True,
) -> Optional[QECDecoderRuntimeEstimate]:
    decoder = normalize_decoder(cfg.decoder)
    stats = qec_code_stats(job, cfg)
    resolved = _resolve_qec_calibration(cfg, code_family=stats.family, decoder=decoder)
    if resolved is None:
        return None
    key, model = resolved

    rounds = int(cfg.rounds) if int(cfg.rounds) > 0 else stats.distance
    batch = max(1, int(cfg.decode_batch_syndromes))
    decode_s = model.estimate_s(
        distance=stats.distance,
        rounds=max(1, rounds),
        batch_size=batch,
        physical_error=float(cfg.physical_error),
    )
    decode_s *= max(0.0, float(cfg.decode_scale))
    if cfg.decoder_timeout_s > 0.0:
        decode_s = min(decode_s, float(cfg.decoder_timeout_s))

    load_s = 0.0
    if model.add_neural_model_load and not bool(job.meta.get("qec_decode_warm", False)):
        load_s = max(0.0, float(cfg.neural_model_load_s))
        if track_state:
            job.meta["qec_decode_warm"] = True

    total_s = decode_s + load_s
    if track_state:
        job.meta["qec_decode_runs"] = int(job.meta.get("qec_decode_runs", 0)) + 1
        job.meta["qec_calibration_source"] = model.source
        job.meta["qec_calibration_version"] = model.calibration_version
        job.meta["qec_calibration_unit_kind"] = model.unit_kind
        job.meta["qec_machine_provider"] = key.machine_provider
        job.meta["qec_allocation_profile"] = key.allocation_profile
        job.meta["qec_decoder_provider"] = key.decoder_provider
        job.meta["qec_decoder_backend"] = key.decoder_backend
        job.meta["qec_decoder_device"] = key.device
        job.meta["qec_calibrated_decode_s"] = decode_s
        job.meta["qec_neural_model_load_s"] = load_s
        allocation = qec_allocation_profile(key.machine_provider, key.allocation_profile)
        if allocation is not None:
            job.meta["qec_allocation_mode"] = allocation.allocation_mode
            job.meta["qec_cpu_model"] = allocation.cpu_model
            job.meta["qec_gpu_model"] = allocation.gpu_model
            job.meta["qec_allocated_gpus"] = allocation.allocated_gpus
            job.meta["qec_allocated_slurm_cpus"] = allocation.allocated_slurm_cpus
            job.meta["qec_allocated_physical_cores"] = allocation.allocated_physical_cores
            job.meta["qec_allocated_memory_gib"] = allocation.allocated_memory_gib

    return QECDecoderRuntimeEstimate(
        total_s=total_s,
        calibrated_decode_s=decode_s,
        unit_kind=model.unit_kind,
        source=model.source,
        calibration_version=model.calibration_version,
        neural_model_load_s=load_s,
    )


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


def qec_stage_queue_light_shared_resource_slack(
    *,
    decode_resource_base: str,
    decode_s: float,
    syndrome_link_s: float,
    feedback_link_s: float,
    light_decode_ratio: float = 0.5,
) -> bool:
    base = str(decode_resource_base or "").strip().upper()
    if base not in {"CPU", "GPU"}:
        return False
    endpoint_s = max(0.0, float(syndrome_link_s)) + max(0.0, float(feedback_link_s))
    if endpoint_s <= 0.0:
        return False
    return max(0.0, float(decode_s)) <= max(0.0, float(light_decode_ratio)) * endpoint_s


def qec_stage_queue_heavy_shared_tail_s(
    *,
    decode_resource_base: str,
    qec_service_s: float,
    decode_s: float,
    syndrome_link_s: float,
    feedback_link_s: float,
    dqc_population_pressure: float,
) -> float:
    base = str(decode_resource_base or "").strip().upper()
    if base not in {"CPU", "GPU"}:
        return 0.0
    if qec_stage_queue_light_shared_resource_slack(
        decode_resource_base=base,
        decode_s=decode_s,
        syndrome_link_s=syndrome_link_s,
        feedback_link_s=feedback_link_s,
    ):
        return 0.0
    service = max(0.0, float(qec_service_s))
    if service <= 0.0:
        return 0.0
    population = max(1.0, float(dqc_population_pressure))
    population_fraction = max(0.0, population - 1.0) / population
    if population_fraction <= 0.0:
        return 0.0
    decode = max(0.0, float(decode_s))
    endpoint = max(0.0, float(syndrome_link_s)) + max(0.0, float(feedback_link_s))
    decode_fraction = decode / max(1e-12, decode + endpoint)
    decode_weight = 0.28 if base == "GPU" else 0.10
    coefficient = 0.08 + decode_weight * decode_fraction
    return min(0.40 * service, coefficient * service * population_fraction)


def qec_stage_queue_light_single_shared_tail_s(
    *,
    decode_resource_base: str,
    decode_s: float,
    syndrome_link_s: float,
    feedback_link_s: float,
    dqc_population_pressure: float,
) -> float:
    base = str(decode_resource_base or "").strip().upper()
    if base not in {"CPU", "GPU"}:
        return 0.0
    if max(1.0, float(dqc_population_pressure)) > 1.0:
        return 0.0
    if not qec_stage_queue_light_shared_resource_slack(
        decode_resource_base=base,
        decode_s=decode_s,
        syndrome_link_s=syndrome_link_s,
        feedback_link_s=feedback_link_s,
    ):
        return 0.0
    endpoint = max(0.0, float(syndrome_link_s)) + max(0.0, float(feedback_link_s))
    return 0.10 * endpoint


def qec_stage_queue_stage_capacities(
    *,
    decode_resource_base: str,
    ctrl_capacity: float,
    decode_capacity: float,
    shared_resource_slack: bool = False,
    auto_shared_resource_slack: bool = False,
    decode_s: float = 0.0,
    syndrome_link_s: float = 0.0,
    feedback_link_s: float = 0.0,
) -> Dict[str, float]:
    ctrl = max(1.0, float(ctrl_capacity))
    decode = max(1.0, float(decode_capacity))
    base = str(decode_resource_base or "").strip().upper()
    syndrome = ctrl
    feedback = ctrl
    coupling = qec_stage_queue_decode_endpoint_coupling(base, decode_capacity=decode)
    use_shared_slack = bool(shared_resource_slack) or (
        bool(auto_shared_resource_slack)
        and qec_stage_queue_light_shared_resource_slack(
            decode_resource_base=base,
            decode_s=decode_s,
            syndrome_link_s=syndrome_link_s,
            feedback_link_s=feedback_link_s,
        )
    )
    if use_shared_slack and base in {"CPU", "GPU"}:
        syndrome = decode
        feedback = decode
        coupling = 0.0
    elif base == "DQC_CTRL":
        syndrome = ctrl
        feedback = ctrl
        coupling = 0.0
    return {
        "ctrl_capacity": ctrl,
        "syndrome_link_capacity": syndrome,
        "decode_capacity": decode,
        "feedback_link_capacity": feedback,
        "decode_endpoint_coupling": max(0.0, min(1.0, coupling)),
    }


def qec_stage_queue_completion_s(
    *,
    rounds: int,
    cycle_s: float,
    readout_s: float,
    syndrome_tx_s: float,
    decode_s: float,
    feedback_tx_s: float,
    apply_s: float,
    ctrl_capacity: int = 1,
    syndrome_link_capacity: int = 1,
    decode_capacity: int = 1,
    feedback_link_capacity: int = 1,
    backlog_limit: int = 1,
    couple_decode_endpoint: bool = False,
    decode_endpoint_coupling: float = 1.0,
) -> float:
    """Approximate QEC drain with a deterministic staged tandem queue.

    Each QEC round arrives every ``cycle_s`` seconds and must pass through
    readout, syndrome transfer, decode, feedback transfer, and control apply.
    Stages preserve dependency order while resource pools preserve queueing
    pressure. This is still a fluid/aggregate model because it returns only
    the final drain time, not per-event trace records.
    """

    r = max(0, int(rounds))
    if r <= 0:
        return 0.0
    cycle = max(1e-12, float(cycle_s))
    stages = (
        max(0.0, float(readout_s)) / float(max(1, int(ctrl_capacity))),
        max(0.0, float(syndrome_tx_s)) / float(max(1, int(syndrome_link_capacity))),
        max(0.0, float(decode_s)) / float(max(1, int(decode_capacity))),
        max(0.0, float(feedback_tx_s)) / float(max(1, int(feedback_link_capacity))),
        max(0.0, float(apply_s)) / float(max(1, int(ctrl_capacity))),
    )
    first_round_latency = sum(stages)
    if couple_decode_endpoint:
        ctrl_lane = stages[0] + stages[4]
        decode_endpoint_stages = stages[1:4]
        decode_endpoint_uncoupled = max(decode_endpoint_stages)
        decode_endpoint_sum = sum(decode_endpoint_stages)
        coupling = min(1.0, max(0.0, float(decode_endpoint_coupling)))
        decode_endpoint_lane = decode_endpoint_uncoupled + coupling * (
            decode_endpoint_sum - decode_endpoint_uncoupled
        )
        bottleneck_spacing = max(cycle, ctrl_lane, decode_endpoint_lane)
    else:
        bottleneck_spacing = max((cycle, *stages))
    return cycle + first_round_latency + float(r - 1) * bottleneck_spacing


def qec_stage_queue_decode_endpoint_coupling(
    decode_resource_base: str,
    *,
    decode_capacity: float = 1.0,
) -> float:
    base = str(decode_resource_base or "").strip().upper()
    if base in ("DQC_CTRL", "QEC_DEDICATED"):
        return 0.0
    if base == "GPU":
        return 1.0
    if base == "CPU":
        return min(0.5, 1.0 / max(1.0, float(decode_capacity)))
    return 0.5


def qec_stage_queue_downstream_backpressure_weight(
    decode_resource_base: str,
    *,
    decode_capacity: float = 1.0,
) -> float:
    base = str(decode_resource_base or "").strip().upper()
    if base == "GPU":
        return 0.5
    if base == "CPU":
        return 0.25 * qec_stage_queue_decode_endpoint_coupling(
            base,
            decode_capacity=decode_capacity,
        )
    return 0.25 * qec_stage_queue_decode_endpoint_coupling(
        base,
        decode_capacity=decode_capacity,
    )


def qec_stage_queue_effective_duration_s(
    *,
    nominal_s: float,
    protected_s: float,
    completion_s: float,
    rounds: float,
    ctrl_s: float,
    decode_s: float,
    syndrome_link_s: float,
    feedback_link_s: float,
    downstream_backpressure_s: float = 0.0,
    downstream_backpressure_weight: float = 0.0,
) -> float:
    """Blend stage-queue replacement and drain-guard timing.

    Light QEC regimes can overlap enough of the staged drain that replacing
    the protected interval with the queue completion time is more accurate.
    Heavy decoder regimes behave like a protected interval plus a drain guard.
    The blend is based on aggregate QEC service relative to protected DQC work,
    so it depends on modeled load rather than a decoder name.
    """

    protected = max(0.0, float(protected_s))
    completion = max(0.0, float(completion_s))
    guard = max(0.0, float(nominal_s)) + max(0.0, completion - protected)
    qec_service = max(0.0, float(rounds)) * (
        max(0.0, float(ctrl_s))
        + max(0.0, float(decode_s))
        + max(0.0, float(syndrome_link_s))
        + max(0.0, float(feedback_link_s))
    )
    load_ratio = qec_service / max(1e-12, protected)
    drain_blend = min(1.0, max(0.0, (load_ratio - 0.5) / 4.0))
    backpressure = max(0.0, float(downstream_backpressure_s)) * min(
        1.0,
        max(0.0, float(downstream_backpressure_weight)),
    )
    return completion + drain_blend * (guard - completion) + backpressure


def qec_stage_queue_retention_s(
    *,
    rounds: float,
    qec_service_s: float,
    protected_s: float,
    completion_s: float,
    active_dqc: int,
    dqc_queue_pressure: float = 1.0,
    dqc_queue_density: float = 0.0,
    dqc_population_pressure: float = 1.0,
    retention_variant: str = "saturated",
) -> float:
    """Estimate collapsed-order retention for chunked sparse-fluid QEC.

    The stage-queue fluid model preserves QEC service demand but collapses many
    micro-events into one duration.  When multiple protected DQC intervals are
    active, this can erase some DQC wait created by short QEC stages repeatedly
    re-entering shared frontiers.  This correction is intentionally zero for a
    single active protected interval and bounded by aggregate QEC service.
    """

    active = max(1, int(active_dqc))
    if active <= 1:
        return 0.0
    pressure = max(0.0, float(dqc_queue_pressure))
    if pressure <= 1.0:
        return 0.0
    density = max(0.0, float(dqc_queue_density))
    density_threshold = 1.5
    if density <= density_threshold:
        return 0.0
    population_pressure = max(0.0, float(dqc_population_pressure))
    if population_pressure <= 1.0:
        return 0.0
    service = max(0.0, float(qec_service_s))
    if service <= 0.0 or float(rounds) <= 0.0:
        return 0.0
    protected = max(1e-12, float(protected_s))
    completion = max(0.0, float(completion_s))
    concurrent_fraction = float(active - 1) / float(active)
    backlog_fraction = min(1.0, max(0.0, pressure - 1.0) / 3.0)
    density_fraction = min(1.0, max(0.0, density - density_threshold) / 1.5)
    variant = str(retention_variant or "saturated").strip().lower()
    if variant in {"population_log", "population_log_tail"}:
        population_fraction = min(3.0, max(0.0, math.log2(max(1.0, population_pressure))))
    else:
        population_fraction = min(1.0, max(0.0, population_pressure - 1.0))
    drain_pressure = max(0.0, completion - protected) / protected
    drain_discount = 1.0 / (1.0 + drain_pressure * drain_pressure)
    if variant in {"tail_boost", "population_log_tail"}:
        tail_multiplier = 1.0 + 0.35 * min(2.0, max(0.0, pressure - 2.0))
    else:
        tail_multiplier = 1.0
    retention = (
        6.4
        * service
        * concurrent_fraction
        * backlog_fraction
        * density_fraction
        * population_fraction
        * drain_discount
        * tail_multiplier
    )
    cap_multiplier = 1.0
    if variant == "light_load_cap":
        load_ratio = service / protected
        lightness = 1.0 / (1.0 + (load_ratio / 2.0) * (load_ratio / 2.0))
        population_boost = 1.0 - (1.0 / population_pressure)
        cap_multiplier += 1.1 * max(0.0, population_boost) * lightness
    return min(0.95 * service * cap_multiplier, retention)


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


__all__ = [
    "QECAllocationProfile",
    "QECCalibrationKey",
    "QECCodeStats",
    "QECConfig",
    "QECDecoderProfile",
    "QECDecoderRuntimeEstimate",
    "QECPowerLawCalibration",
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
    "qec_allocation_profile",
    "qec_calibrated_decode_estimate",
    "qec_calibrated_model",
    "qec_code_stats",
    "qec_stage_queue_decode_endpoint_coupling",
    "qec_stage_queue_completion_s",
    "qec_stage_queue_downstream_backpressure_weight",
    "qec_stage_queue_effective_duration_s",
    "qec_stage_queue_heavy_shared_tail_s",
    "qec_stage_queue_light_single_shared_tail_s",
    "qec_stage_queue_light_shared_resource_slack",
    "qec_stage_queue_retention_s",
    "qec_stage_queue_retention_variant",
    "qec_stage_queue_stage_capacities",
    "qec_uses_auto_stage_queue_fluid",
    "qec_uses_chunked_stage_queue_fluid",
    "qec_uses_dynamic_fluid",
    "qec_uses_fluid",
    "qec_uses_full_stage",
    "qec_uses_shared_resource_slack_fluid",
    "qec_uses_stage_queue_fluid",
    "qec_decode_time_s",
    "qec_feedback_bytes",
    "qec_next_stage",
    "qec_syndrome_bytes",
    "validate_qec_config",
]
