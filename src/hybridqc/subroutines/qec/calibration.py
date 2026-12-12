"""Grounded decoder calibrations and allocation-profile selection."""

from __future__ import annotations

import math
from dataclasses import dataclass
from typing import Dict, List, Optional, Tuple

from hybridqc.workloads.spec import JobSpec

from .codes import normalize_code_family, qec_code_stats
from .config import QECConfig
from .profiles import normalize_decoder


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
