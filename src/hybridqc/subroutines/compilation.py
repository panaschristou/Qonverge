"""Compilation subroutine configuration and stage transitions."""

from __future__ import annotations

from dataclasses import dataclass
import math
from typing import Dict, Optional

from hybridqc.simulator.workloads.spec import Device, JobSpec, Stage

COMPILATION_STAGES: tuple[Stage, ...] = (
    "COMPILATION_ANALYZE",
    "COMPILATION_ROUTE",
    "COMPILATION_IR_TX",
)


@dataclass(frozen=True)
class CompilationVariantProfile:
    analyze_s: float
    route_s: float
    ir_tx_bytes: int
    routing_factor: float


_COMPILATION_PROFILES: Dict[str, CompilationVariantProfile] = {
    # Calibrated against transpilation benchmark ranges from Qiskit Benchpress/SABRE docs.
    "latency_optimized": CompilationVariantProfile(
        analyze_s=30e-3,
        route_s=80e-3,
        ir_tx_bytes=72_000,
        routing_factor=1.00,
    ),
    "noise_aware": CompilationVariantProfile(
        analyze_s=60e-3,
        route_s=180e-3,
        ir_tx_bytes=120_000,
        routing_factor=1.40,
    ),
    "connectivity_aware": CompilationVariantProfile(
        analyze_s=50e-3,
        route_s=150e-3,
        ir_tx_bytes=104_000,
        routing_factor=1.25,
    ),
    "resource_constrained": CompilationVariantProfile(
        analyze_s=80e-3,
        route_s=220e-3,
        ir_tx_bytes=88_000,
        routing_factor=1.60,
    ),
    "controlled_error": CompilationVariantProfile(
        analyze_s=90e-3,
        route_s=260e-3,
        ir_tx_bytes=132_000,
        routing_factor=1.75,
    ),
    "rl_routing": CompilationVariantProfile(
        analyze_s=95e-3,
        route_s=210e-3,
        ir_tx_bytes=118_000,
        routing_factor=1.45,
    ),
    "noise_adaptive_sabre": CompilationVariantProfile(
        analyze_s=70e-3,
        route_s=190e-3,
        ir_tx_bytes=126_000,
        routing_factor=1.35,
    ),
}


@dataclass
class CompilationConfig:
    enabled: bool = False
    variant: str = "latency_optimized"
    compile_device: Device = "CPU"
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

    analyze_s: Optional[float] = None
    route_s: Optional[float] = None
    ir_tx_bytes: Optional[int] = None


def normalize_variant(variant: str) -> str:
    v = variant.strip().lower()
    if v not in _COMPILATION_PROFILES:
        raise ValueError(f"Unsupported compilation variant '{variant}'")
    return v


def variant_profile(variant: str) -> CompilationVariantProfile:
    return _COMPILATION_PROFILES[normalize_variant(variant)]


def compilation_next_stage(stage: Stage) -> Optional[Stage]:
    if stage not in COMPILATION_STAGES:
        return None
    idx = COMPILATION_STAGES.index(stage)
    if idx + 1 >= len(COMPILATION_STAGES):
        return None
    return COMPILATION_STAGES[idx + 1]


def ensure_compilation_state(job: JobSpec, cfg: CompilationConfig) -> None:
    if not cfg.enabled:
        return
    meta = job.meta
    if "dqc_send_count" not in meta:
        meta["dqc_send_count"] = 0
    if "compilation_compiled_send_count" not in meta:
        meta["compilation_compiled_send_count"] = 0
    if "compilation_runs" not in meta:
        meta["compilation_runs"] = 0
    if "compilation_cache_hits" not in meta:
        meta["compilation_cache_hits"] = 0
    if "compilation_cache_hit" not in meta:
        meta["compilation_cache_hit"] = False
    depth = _effective_depth(job)
    g2 = int(job.gate_count_2q or 0)
    if g2 <= 0:
        g2 = max(1, int(round(0.35 * _effective_gate_volume(job, depth))))
    output_depth = max(1, int(math.ceil(float(depth) * max(0.0, float(cfg.output_depth_factor)))))
    output_2q = max(0, int(math.ceil(float(g2) * max(0.0, float(cfg.output_2q_gate_factor)))))
    if cfg.max_depth > 0:
        output_depth = min(output_depth, int(cfg.max_depth))
    if cfg.max_2q_gate_count > 0:
        output_2q = min(output_2q, int(cfg.max_2q_gate_count))
    cache_scope = "global"
    if cfg.structure_signature or cfg.topology_signature or cfg.calibration_signature:
        parts = []
        if cfg.structure_signature:
            parts.append("structure")
        if cfg.topology_signature:
            parts.append("topology")
        if cfg.calibration_signature:
            parts.append("calibration")
        cache_scope = "+".join(parts)
    meta["compilation_variant"] = normalize_variant(cfg.variant)
    meta["compilation_routing_heuristic"] = str(cfg.routing_heuristic).strip().lower()
    meta["compilation_error_budget"] = max(0.0, float(cfg.compile_error_budget))
    meta["compilation_output_depth"] = output_depth
    meta["compilation_output_2q_gates"] = output_2q
    meta["compilation_target_basis_size"] = max(0, int(cfg.target_basis_size))
    meta["compilation_approximation_level"] = min(1.0, max(0.0, float(cfg.approximation_level)))
    meta["compilation_calibration_change_rate"] = max(0.0, float(cfg.calibration_change_rate))
    meta["compilation_parameter_only_recompile"] = bool(cfg.parameter_only_recompile)
    meta["compilation_cache_scope"] = cache_scope
    meta["compilation_accelerator_mode"] = str(cfg.accelerator_mode).strip().lower()
    meta["compilation_workers"] = max(1, int(cfg.compile_workers))


def note_send_dqc(job: JobSpec, cfg: CompilationConfig) -> None:
    if not cfg.enabled:
        return
    ensure_compilation_state(job, cfg)
    job.meta["dqc_send_count"] = int(job.meta.get("dqc_send_count", 0)) + 1


def needs_compilation(job: JobSpec, cfg: CompilationConfig) -> bool:
    if not cfg.enabled:
        return False
    ensure_compilation_state(job, cfg)
    compiled_send_count = int(job.meta.get("compilation_compiled_send_count", 0))
    send_count = int(job.meta.get("dqc_send_count", 0))
    if cfg.per_dqc:
        return compiled_send_count <= send_count
    return compiled_send_count <= 0


def start_compilation(job: JobSpec, cfg: CompilationConfig, randu: float) -> None:
    if not cfg.enabled:
        return
    ensure_compilation_state(job, cfg)
    cache_hit = cfg.cache_enabled and (randu < cfg.cache_hit_rate)
    job.meta["compilation_cache_hit"] = bool(cache_hit)


def complete_compilation(job: JobSpec, cfg: CompilationConfig) -> None:
    if not cfg.enabled:
        return
    ensure_compilation_state(job, cfg)
    job.meta["compilation_runs"] = int(job.meta.get("compilation_runs", 0)) + 1
    if bool(job.meta.get("compilation_cache_hit", False)):
        job.meta["compilation_cache_hits"] = int(job.meta.get("compilation_cache_hits", 0)) + 1
    send_count = int(job.meta.get("dqc_send_count", 0))
    if cfg.per_dqc:
        job.meta["compilation_compiled_send_count"] = send_count + 1
    else:
        job.meta["compilation_compiled_send_count"] = 1


def stage_time_s(job: JobSpec, cfg: CompilationConfig, stage: Stage) -> float:
    ensure_compilation_state(job, cfg)
    prof = variant_profile(cfg.variant)
    cache_factor = cfg.cache_hit_factor if bool(job.meta.get("compilation_cache_hit", False)) else 1.0
    depth = int(job.dqc_depth or 0)
    qubits = max(1, int(job.dqc_logical_qubits))
    depth_factor = 1.0 + (max(0, depth - 600) / 3000.0)
    qubit_factor = 1.0 + (qubits / 128.0)
    heuristic = str(cfg.routing_heuristic).strip().lower()
    heuristic_factor = {
        "sabre": 1.0,
        "noise_adaptive_sabre": 1.18,
        "rl_routing": 0.88,
        "controlled_error": 1.30,
        "lookahead": 1.12,
    }.get(heuristic, 1.05)
    accelerator = str(cfg.accelerator_mode).strip().lower()
    accelerator_factor = {
        "none": 1.0,
        "cpu": 1.0,
        "gpu": 0.58,
        "batch_gpu": 0.42,
    }.get(accelerator, 1.0)
    workers = max(1, int(cfg.compile_workers))
    worker_factor = 1.0 / min(4.0, math.sqrt(float(workers)))
    drift_factor = 1.0 + max(0.0, float(cfg.calibration_change_rate))
    approximation_factor = 1.0 - 0.35 * min(1.0, max(0.0, float(cfg.approximation_level)))
    output_factor = max(
        0.2,
        0.5 * max(0.0, float(cfg.output_depth_factor))
        + 0.5 * max(0.0, float(cfg.output_2q_gate_factor)),
    )
    speed_factor = accelerator_factor * worker_factor * approximation_factor
    if stage == "COMPILATION_ANALYZE":
        base = prof.analyze_s if cfg.analyze_s is None else float(cfg.analyze_s)
        return max(0.0, base * depth_factor * qubit_factor * cache_factor * drift_factor * speed_factor)
    if stage == "COMPILATION_ROUTE":
        base = prof.route_s if cfg.route_s is None else float(cfg.route_s)
        return max(
            0.0,
            base
            * depth_factor
            * qubit_factor
            * prof.routing_factor
            * heuristic_factor
            * cache_factor
            * drift_factor
            * output_factor
            * speed_factor,
        )
    if stage == "COMPILATION_IR_TX":
        return 0.0
    raise ValueError(f"Unknown compilation stage {stage}")


def _effective_depth(job: JobSpec) -> int:
    depth = int(job.dqc_depth or 0)
    if depth > 0:
        return depth
    g1 = int(job.gate_count_1q or 0)
    g2 = int(job.gate_count_2q or 0)
    if g1 > 0 or g2 > 0:
        qubits = max(1, int(job.dqc_logical_qubits))
        layers = max(1, qubits + qubits // 2)
        return max(1, math.ceil((g1 + g2) / layers))
    if float(job.dqc_circuit_len_us) > 0.0:
        return max(1, int(round(float(job.dqc_circuit_len_us) / 0.1)))
    return 1


def _effective_gate_volume(job: JobSpec, depth: int) -> float:
    g1 = int(job.gate_count_1q or 0)
    g2 = int(job.gate_count_2q or 0)
    if g1 > 0 or g2 > 0:
        return float(g1 + 2 * g2)
    qubits = max(1, int(job.dqc_logical_qubits))
    return float(depth * max(1, qubits // 2))


def payload_bytes(job: JobSpec, cfg: CompilationConfig, stage: Stage) -> int:
    if stage != "COMPILATION_IR_TX":
        return 0
    ensure_compilation_state(job, cfg)
    prof = variant_profile(cfg.variant)
    base = prof.ir_tx_bytes if cfg.ir_tx_bytes is None else int(cfg.ir_tx_bytes)
    qubits = max(1, int(job.dqc_logical_qubits))
    circuits = max(1, int(job.dqc_num_circuits))
    params = max(0, int(job.param_count or 0))
    depth = max(1, int(job.meta.get("compilation_output_depth", _effective_depth(job))))
    gate_volume = _effective_gate_volume(job, depth)
    if "compilation_output_2q_gates" in job.meta:
        gate_volume = max(gate_volume, 2.0 * float(job.meta["compilation_output_2q_gates"]))
    structural_bytes = (
        72.0 * qubits
        + 12.0 * depth
        + 18.0 * params
        + 96.0 * circuits
        + 1.6 * gate_volume
    )
    batching_factor = 1.0 + min(1.0, math.log2(circuits + 1.0) / 5.0)
    basis_factor = 1.0 + min(0.35, max(0, int(cfg.target_basis_size)) / 32.0)
    variant_factor = (0.85 + 0.25 * float(prof.routing_factor)) * basis_factor
    payload = float(base) + structural_bytes * batching_factor * variant_factor
    return max(0, int(round(payload)))


def validate_compilation_config(cfg: CompilationConfig) -> None:
    normalize_variant(cfg.variant)
    if cfg.compile_device not in ("CPU", "GPU"):
        raise ValueError("Compilation compile_device must be CPU or GPU")
    if not (0.0 <= cfg.cache_hit_rate <= 1.0):
        raise ValueError("Compilation cache_hit_rate must be in [0,1]")
    if cfg.cache_hit_factor <= 0.0:
        raise ValueError("Compilation cache_hit_factor must be > 0")
    if cfg.compile_error_budget < 0.0:
        raise ValueError("Compilation compile_error_budget must be >= 0")
    if int(cfg.max_2q_gate_count) < 0:
        raise ValueError("Compilation max_2q_gate_count must be >= 0")
    if int(cfg.max_depth) < 0:
        raise ValueError("Compilation max_depth must be >= 0")
    if int(cfg.target_basis_size) < 0:
        raise ValueError("Compilation target_basis_size must be >= 0")
    if not (0.0 <= cfg.approximation_level <= 1.0):
        raise ValueError("Compilation approximation_level must be in [0,1]")
    if cfg.calibration_change_rate < 0.0:
        raise ValueError("Compilation calibration_change_rate must be >= 0")
    if cfg.output_depth_factor < 0.0:
        raise ValueError("Compilation output_depth_factor must be >= 0")
    if cfg.output_2q_gate_factor < 0.0:
        raise ValueError("Compilation output_2q_gate_factor must be >= 0")
    if int(cfg.compile_workers) <= 0:
        raise ValueError("Compilation compile_workers must be >= 1")


__all__ = [
    "COMPILATION_STAGES",
    "CompilationConfig",
    "complete_compilation",
    "compilation_next_stage",
    "ensure_compilation_state",
    "needs_compilation",
    "note_send_dqc",
    "payload_bytes",
    "stage_time_s",
    "start_compilation",
    "validate_compilation_config",
    "variant_profile",
]
