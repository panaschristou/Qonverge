"""Quantum error mitigation configuration and stage transitions."""

from __future__ import annotations

from dataclasses import dataclass
import math
from statistics import fmean
from typing import Dict, Optional, Tuple

from hybridqc.simulator.workloads.spec import Device, JobSpec, Stage

QEM_PRE_STAGES: tuple[Stage, ...] = (
    "QEM_CALIBRATE",
    "QEM_CALIB_TX",
)

QEM_POST_STAGES: tuple[Stage, ...] = (
    "QEM_APPLY",
)

QEM_STAGES: tuple[Stage, ...] = QEM_PRE_STAGES + QEM_POST_STAGES


@dataclass(frozen=True)
class QEMVariantProfile:
    calibrate_s: float
    apply_s: float
    calibration_bytes: int
    mitigation_bytes: int
    exec_multiplier: float


_QEM_PROFILES: Dict[str, QEMVariantProfile] = {
    "readout_mitigation": QEMVariantProfile(
        calibrate_s=1.5e-3,
        apply_s=1.2e-3,
        calibration_bytes=18_000,
        mitigation_bytes=16_000,
        exec_multiplier=1.0,
    ),
    "zne": QEMVariantProfile(
        calibrate_s=0.8e-3,
        apply_s=2.2e-3,
        calibration_bytes=14_000,
        mitigation_bytes=22_000,
        exec_multiplier=2.0,
    ),
    "pec": QEMVariantProfile(
        calibrate_s=1.0e-3,
        apply_s=3.2e-3,
        calibration_bytes=20_000,
        mitigation_bytes=26_000,
        exec_multiplier=4.0,
    ),
    "symmetry_verification": QEMVariantProfile(
        calibrate_s=0.4e-3,
        apply_s=1.7e-3,
        calibration_bytes=8_000,
        mitigation_bytes=12_000,
        exec_multiplier=1.15,
    ),
}


@dataclass
class QEMConfig:
    enabled: bool = False
    variant: str = "readout_mitigation"
    calibration_device: Device = "CPU"
    apply_device: Device = "GPU"
    calibrate_once: bool = True

    zne_scale_factors: Tuple[float, ...] = (1.0, 2.0, 3.0)
    pec_gamma: float = 2.0
    execution_scale_cap: float = 64.0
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

    calibrate_s: Optional[float] = None
    apply_s: Optional[float] = None
    calibration_bytes: Optional[int] = None
    mitigation_bytes: Optional[int] = None


def normalize_variant(variant: str) -> str:
    v = variant.strip().lower()
    if v not in _QEM_PROFILES:
        raise ValueError(f"Unsupported QEM variant '{variant}'")
    return v


def variant_profile(variant: str) -> QEMVariantProfile:
    return _QEM_PROFILES[normalize_variant(variant)]


def qem_next_pre_stage(stage: Stage) -> Optional[Stage]:
    if stage not in QEM_PRE_STAGES:
        return None
    idx = QEM_PRE_STAGES.index(stage)
    if idx + 1 >= len(QEM_PRE_STAGES):
        return None
    return QEM_PRE_STAGES[idx + 1]


def qem_next_post_stage(stage: Stage) -> Optional[Stage]:
    if stage not in QEM_POST_STAGES:
        return None
    idx = QEM_POST_STAGES.index(stage)
    if idx + 1 >= len(QEM_POST_STAGES):
        return None
    return QEM_POST_STAGES[idx + 1]


def ensure_qem_state(job: JobSpec, cfg: QEMConfig) -> None:
    if not cfg.enabled:
        return
    meta = job.meta
    if "qem_calibrated" not in meta:
        meta["qem_calibrated"] = False
    if "qem_calibration_runs" not in meta:
        meta["qem_calibration_runs"] = 0
    if "qem_apply_runs" not in meta:
        meta["qem_apply_runs"] = 0
    meta["qem_variant"] = normalize_variant(cfg.variant)
    meta["qem_sample_overhead"] = max(1.0, float(cfg.sample_overhead))
    meta["qem_variance_overhead"] = max(1.0, float(cfg.variance_overhead))
    meta["qem_bias_reduction"] = min(1.0, max(0.0, float(cfg.bias_reduction)))
    meta["qem_target_confidence"] = min(0.999999, max(0.0, float(cfg.target_confidence)))
    meta["qem_noise_drift_rate"] = max(0.0, float(cfg.noise_drift_rate))
    meta["qem_calibration_failure_rate"] = min(1.0, max(0.0, float(cfg.calibration_failure_rate)))
    meta["qem_dynamic_circuit"] = bool(cfg.dynamic_circuit)
    meta["qem_logical_qem"] = bool(cfg.logical_qem)
    meta["qem_effective_noise_scale"] = max(0.0, float(cfg.logical_noise_scale)) * (
        1.0 + max(0.0, float(cfg.noise_drift_rate))
    )


def needs_calibration(job: JobSpec, cfg: QEMConfig) -> bool:
    if not cfg.enabled:
        return False
    ensure_qem_state(job, cfg)
    if cfg.calibrate_once:
        return not bool(job.meta.get("qem_calibrated", False))
    return True


def mark_calibrated(job: JobSpec, cfg: QEMConfig) -> None:
    if not cfg.enabled:
        return
    ensure_qem_state(job, cfg)
    job.meta["qem_calibrated"] = True
    job.meta["qem_calibration_runs"] = int(job.meta.get("qem_calibration_runs", 0)) + 1


def mark_applied(job: JobSpec, cfg: QEMConfig) -> None:
    if not cfg.enabled:
        return
    ensure_qem_state(job, cfg)
    job.meta["qem_apply_runs"] = int(job.meta.get("qem_apply_runs", 0)) + 1


def exec_multiplier(cfg: QEMConfig) -> float:
    if not cfg.enabled:
        return 1.0
    prof = variant_profile(cfg.variant)
    variant = normalize_variant(cfg.variant)
    if variant == "zne":
        # ZNE runtime scales with the number/magnitude of noise scale factors.
        scales = tuple(float(x) for x in cfg.zne_scale_factors if x > 0.0)
        if scales:
            mult = float(fmean(scales))
        else:
            mult = prof.exec_multiplier
    elif variant == "pec":
        # PEC sampling overhead scales as gamma^2.
        mult = max(1.0, float(cfg.pec_gamma) ** 2.0)
    else:
        mult = prof.exec_multiplier
    mult *= max(1.0, float(cfg.sample_overhead))
    return min(float(cfg.execution_scale_cap), max(1.0, mult))


def mitigation_metrics(job: JobSpec, cfg: QEMConfig) -> dict[str, float]:
    """Return runtime/quality metadata for QEM models used by scheduling.

    The simulator does not claim to compute a mitigated observable. These values
    expose the knobs that drive runtime and payload costs, so experiments can
    model ZNE/PEC/readout/logical-QEM tradeoffs consistently.
    """

    ensure_qem_state(job, cfg)
    return {
        "sample_overhead": max(1.0, float(job.meta.get("qem_sample_overhead", 1.0))),
        "variance_overhead": max(1.0, float(job.meta.get("qem_variance_overhead", 1.0))),
        "bias_reduction": min(1.0, max(0.0, float(job.meta.get("qem_bias_reduction", 0.0)))),
        "target_confidence": min(0.999999, max(0.0, float(job.meta.get("qem_target_confidence", 0.95)))),
        "effective_noise_scale": max(0.0, float(job.meta.get("qem_effective_noise_scale", 1.0))),
        "calibration_failure_rate": min(
            1.0,
            max(0.0, float(job.meta.get("qem_calibration_failure_rate", 0.0))),
        ),
    }


def stage_time_s(job: JobSpec, cfg: QEMConfig, stage: Stage) -> float:
    prof = variant_profile(cfg.variant)
    if stage == "QEM_CALIBRATE":
        base = prof.calibrate_s if cfg.calibrate_s is None else float(cfg.calibrate_s)
        dim = max(1.0, float(job.dqc_logical_qubits) / 32.0)
        refresh = max(0.0, float(cfg.calibration_refresh_s))
        stabilization = max(0.0, float(cfg.stabilization_overhead_s))
        return max(0.0, base * dim + refresh + stabilization)
    if stage == "QEM_CALIB_TX":
        return 0.0
    if stage == "QEM_APPLY":
        base = prof.apply_s if cfg.apply_s is None else float(cfg.apply_s)
        size = max(1.0, float(job.dqc_num_circuits) / 64.0)
        confidence = max(
            1.0,
            -math.log10(max(1e-12, 1.0 - float(cfg.target_confidence))) / -math.log10(0.05),
        )
        variance = math.sqrt(max(1.0, float(cfg.variance_overhead)))
        dynamic = 1.15 if cfg.dynamic_circuit else 1.0
        return max(0.0, base * size * confidence * variance * dynamic)
    raise ValueError(f"Unknown QEM stage {stage}")


def _shot_scale(job: JobSpec) -> float:
    return max(1.0, math.sqrt(float(max(1, int(job.dqc_shots)))))


def _variant_complexity(cfg: QEMConfig) -> float:
    variant = normalize_variant(cfg.variant)
    if variant == "zne":
        n_scales = max(1, len(tuple(float(x) for x in cfg.zne_scale_factors if x > 0.0)))
        return 1.0 + 0.45 * float(n_scales)
    if variant == "pec":
        return 1.0 + 0.35 * min(8.0, float(cfg.pec_gamma) ** 2.0)
    if variant == "symmetry_verification":
        return 1.1
    return 1.0


def _channel_complexity(cfg: QEMConfig) -> float:
    return (
        max(1.0, float(cfg.measurement_channel_factor))
        * max(1.0, float(cfg.crosstalk_factor))
        * max(1.0, math.sqrt(max(1.0, float(cfg.variance_overhead))))
        * (1.2 if cfg.dynamic_circuit else 1.0)
    )


def payload_bytes(job: JobSpec, cfg: QEMConfig, stage: Stage) -> int:
    prof = variant_profile(cfg.variant)
    qubits = max(1, int(job.dqc_logical_qubits))
    circuits = max(1, int(job.dqc_num_circuits))
    params = max(0, int(job.param_count or 0))
    shot_scale = _shot_scale(job)
    complexity = _variant_complexity(cfg) * _channel_complexity(cfg)
    if stage == "QEM_CALIB_TX":
        if cfg.calibration_bytes is not None:
            return max(0, int(cfg.calibration_bytes))
        payload = (
            float(prof.calibration_bytes)
            + 320.0 * qubits
            + 10.0 * qubits * qubits
            + 32.0 * circuits
            + 6.0 * qubits * shot_scale
        ) * complexity
        return max(0, int(round(payload)))
    if stage == "QEM_APPLY":
        if cfg.mitigation_bytes is not None:
            return max(0, int(cfg.mitigation_bytes))
        result_bytes = max(0, int(job.dqc_out_bytes))
        payload = (
            float(prof.mitigation_bytes)
            + 0.35 * float(result_bytes)
            + 96.0 * circuits
            + 28.0 * qubits
            + 18.0 * params
            + 4.0 * circuits * shot_scale
        ) * complexity
        return max(0, int(round(payload)))
    return 0


def validate_qem_config(cfg: QEMConfig) -> None:
    normalize_variant(cfg.variant)
    if cfg.calibration_device not in ("CPU", "GPU"):
        raise ValueError("QEM calibration_device must be CPU or GPU")
    if cfg.apply_device not in ("CPU", "GPU"):
        raise ValueError("QEM apply_device must be CPU or GPU")
    if cfg.pec_gamma <= 0.0:
        raise ValueError("QEM pec_gamma must be > 0")
    if cfg.execution_scale_cap < 1.0:
        raise ValueError("QEM execution_scale_cap must be >= 1")
    if cfg.sample_overhead < 1.0:
        raise ValueError("QEM sample_overhead must be >= 1")
    if cfg.variance_overhead < 1.0:
        raise ValueError("QEM variance_overhead must be >= 1")
    if not (0.0 <= cfg.bias_reduction <= 1.0):
        raise ValueError("QEM bias_reduction must be in [0,1]")
    if not (0.0 <= cfg.target_confidence < 1.0):
        raise ValueError("QEM target_confidence must be in [0,1)")
    if cfg.noise_drift_rate < 0.0:
        raise ValueError("QEM noise_drift_rate must be >= 0")
    if cfg.calibration_refresh_s < 0.0:
        raise ValueError("QEM calibration_refresh_s must be >= 0")
    if cfg.stabilization_overhead_s < 0.0:
        raise ValueError("QEM stabilization_overhead_s must be >= 0")
    if not (0.0 <= cfg.calibration_failure_rate <= 1.0):
        raise ValueError("QEM calibration_failure_rate must be in [0,1]")
    if cfg.measurement_channel_factor < 1.0:
        raise ValueError("QEM measurement_channel_factor must be >= 1")
    if cfg.crosstalk_factor < 1.0:
        raise ValueError("QEM crosstalk_factor must be >= 1")
    if cfg.logical_noise_scale < 0.0:
        raise ValueError("QEM logical_noise_scale must be >= 0")


__all__ = [
    "QEM_POST_STAGES",
    "QEM_PRE_STAGES",
    "QEM_STAGES",
    "QEMConfig",
    "ensure_qem_state",
    "exec_multiplier",
    "mark_applied",
    "mark_calibrated",
    "mitigation_metrics",
    "needs_calibration",
    "payload_bytes",
    "qem_next_post_stage",
    "qem_next_pre_stage",
    "stage_time_s",
    "validate_qem_config",
    "variant_profile",
]
