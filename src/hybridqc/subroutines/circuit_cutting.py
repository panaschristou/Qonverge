"""Circuit-cutting subroutine configuration and stage transitions."""

from __future__ import annotations

from dataclasses import dataclass
import math
from typing import Dict, Optional

from hybridqc.simulator.workloads.spec import Device, JobSpec, Stage

CUT_PRE_STAGES: tuple[Stage, ...] = (
    "CUT_SELECT",
    "CUT_METADATA_TX",
    "CUT_PREPARE",
)

CUT_POST_STAGES: tuple[Stage, ...] = (
    "CUT_RESULT_TX",
    "CUT_RECONSTRUCT",
)

CUTTING_STAGES: tuple[Stage, ...] = CUT_PRE_STAGES + CUT_POST_STAGES


@dataclass(frozen=True)
class CircuitCuttingVariantProfile:
    select_s: float
    prepare_s: float
    reconstruct_s: float
    metadata_bytes: int
    result_bytes: int
    base_sampling_overhead: float
    base_fragment_count: int


_CUTTING_PROFILES: Dict[str, CircuitCuttingVariantProfile] = {
    # QPD shot-overhead bases follow common cutting references:
    # wire cuts ~16^k and gate cuts ~9^k.
    "wire_cutting_qpd": CircuitCuttingVariantProfile(
        select_s=2.5e-3,
        prepare_s=1.2e-3,
        reconstruct_s=3.8e-3,
        metadata_bytes=28_000,
        result_bytes=48_000,
        base_sampling_overhead=16.0,
        base_fragment_count=2,
    ),
    "gate_cutting_qpd": CircuitCuttingVariantProfile(
        select_s=2.2e-3,
        prepare_s=1.5e-3,
        reconstruct_s=4.2e-3,
        metadata_bytes=34_000,
        result_bytes=64_000,
        base_sampling_overhead=9.0,
        base_fragment_count=2,
    ),
    "dynamic_cut_selection": CircuitCuttingVariantProfile(
        select_s=3.0e-3,
        prepare_s=1.4e-3,
        reconstruct_s=4.8e-3,
        metadata_bytes=36_000,
        result_bytes=72_000,
        base_sampling_overhead=12.0,
        base_fragment_count=2,
    ),
}


@dataclass
class CircuitCuttingConfig:
    enabled: bool = False
    variant: str = "dynamic_cut_selection"
    optimizer_device: Device = "CPU"
    reconstruction_device: Device = "GPU"
    precompute_once: bool = True

    wire_cuts: int = 1
    gate_cuts: int = 1
    max_subcircuit_qubits: int = 32
    max_subcircuit_depth: int = 600
    max_sampling_overhead: float = 1024.0
    max_exec_multiplier: float = 1024.0
    overhead_power: float = 1.0
    execution_model: str = "sampled_qpd"
    scheduling_mode: str = "multiplier_only"
    num_samples: int = 1000
    max_scheduler_fragments: int = 16
    depth_fallback_gate_us: float = 0.1
    dynamic_max_cuts: int = 32
    dynamic_min_cuts: int = 0
    dynamic_interaction_weight: float = 1.0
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

    metadata_bytes: Optional[int] = None
    result_bytes: Optional[int] = None

    select_s: Optional[float] = None
    prepare_s: Optional[float] = None
    reconstruct_s: Optional[float] = None

    select_s_per_cut: float = 3.0e-4
    prepare_s_per_fragment: float = 1.5e-4
    reconstruct_s_per_fragment: float = 3.0e-4


def normalize_variant(variant: str) -> str:
    v = variant.strip().lower()
    if v not in _CUTTING_PROFILES:
        raise ValueError(f"Unsupported circuit-cutting variant '{variant}'")
    return v


def variant_profile(variant: str) -> CircuitCuttingVariantProfile:
    return _CUTTING_PROFILES[normalize_variant(variant)]


def cutting_next_pre_stage(stage: Stage) -> Optional[Stage]:
    if stage not in CUT_PRE_STAGES:
        return None
    idx = CUT_PRE_STAGES.index(stage)
    if idx + 1 >= len(CUT_PRE_STAGES):
        return None
    return CUT_PRE_STAGES[idx + 1]


def cutting_next_post_stage(stage: Stage) -> Optional[Stage]:
    if stage not in CUT_POST_STAGES:
        return None
    idx = CUT_POST_STAGES.index(stage)
    if idx + 1 >= len(CUT_POST_STAGES):
        return None
    return CUT_POST_STAGES[idx + 1]


def _cut_count(job: JobSpec, cfg: CircuitCuttingConfig) -> int:
    variant = normalize_variant(cfg.variant)
    if variant == "wire_cutting_qpd":
        return max(0, int(cfg.wire_cuts))
    if variant == "gate_cutting_qpd":
        return max(0, int(cfg.gate_cuts))
    q = max(1, int(job.dqc_logical_qubits))
    target_q = max(1, int(cfg.max_subcircuit_qubits))
    qubit_cuts = max(0, math.ceil(q / target_q) - 1)

    depth = int(job.dqc_depth or 0)
    if depth <= 0:
        g1 = int(job.gate_count_1q or 0)
        g2 = int(job.gate_count_2q or 0)
        if g1 > 0 or g2 > 0:
            # Conservative layer-capacity estimate from available qubits.
            q_layers = max(1, q + q // 2)
            depth = max(1, math.ceil((g1 + g2) / q_layers))
        elif cfg.depth_fallback_gate_us > 0.0 and float(job.dqc_circuit_len_us) > 0.0:
            depth = max(1, math.ceil(float(job.dqc_circuit_len_us) / float(cfg.depth_fallback_gate_us)))
        else:
            depth = 1
    target_depth = max(1, int(cfg.max_subcircuit_depth))
    depth_cuts = max(0, math.ceil(depth / target_depth) - 1)

    interaction = int(round(min(qubit_cuts, depth_cuts) * max(0.0, float(cfg.dynamic_interaction_weight))))
    cuts = qubit_cuts + depth_cuts + interaction
    cuts = max(int(cfg.dynamic_min_cuts), cuts)
    cuts = min(int(cfg.dynamic_max_cuts), cuts)
    return max(0, cuts)


def ensure_cutting_state(job: JobSpec, cfg: CircuitCuttingConfig) -> None:
    if not cfg.enabled:
        return
    meta = job.meta
    if cfg.precompute_once and "cutting_exec_multiplier" in meta:
        return
    prof = variant_profile(cfg.variant)
    cuts = _cut_count(job, cfg)
    fragments = prof.base_fragment_count + max(0, cuts - 1)
    if cfg.qpd_gamma > 0.0:
        qpd_gamma = float(cfg.qpd_gamma)
    elif cuts <= 0:
        qpd_gamma = 1.0
    else:
        qpd_gamma = float(prof.base_sampling_overhead ** (0.5 * cuts))
    if cfg.max_gamma > 0.0:
        qpd_gamma = min(qpd_gamma, float(cfg.max_gamma))
    qpd_gamma = max(1.0, qpd_gamma)
    gamma_squared = qpd_gamma * qpd_gamma
    if cuts <= 0:
        sampling_overhead = 1.0
    elif cfg.qpd_gamma > 0.0:
        sampling_overhead = gamma_squared
    else:
        sampling_overhead = prof.base_sampling_overhead ** cuts
    sampling_overhead = min(float(cfg.max_sampling_overhead), float(sampling_overhead))
    exec_multiplier_exact = max(1.0, sampling_overhead ** float(cfg.overhead_power))
    exec_multiplier_exact = min(float(cfg.max_exec_multiplier), exec_multiplier_exact)
    baseline_shots = max(1, int(getattr(job, "dqc_shots", 1)))
    sampled_ratio = max(1.0, float(cfg.num_samples) / float(baseline_shots))
    exec_multiplier_sampled = min(exec_multiplier_exact, sampled_ratio)

    mode = str(cfg.execution_model).strip().lower()
    if mode == "exact_qpd":
        exec_multiplier = exec_multiplier_exact
    elif mode == "sampled_qpd":
        exec_multiplier = exec_multiplier_sampled
    else:
        raise ValueError(f"Unsupported circuit-cutting execution_model '{cfg.execution_model}'")

    shot_strategy = str(cfg.shot_allocation_strategy).strip().lower()
    meta["cutting_variant"] = normalize_variant(cfg.variant)
    meta["cutting_cuts"] = cuts
    meta["cutting_fragment_count"] = fragments
    meta["cutting_qpd_gamma"] = qpd_gamma
    meta["cutting_gamma_squared"] = gamma_squared
    meta["cutting_sampling_overhead"] = sampling_overhead
    meta["cutting_exec_multiplier_exact"] = exec_multiplier_exact
    meta["cutting_exec_multiplier_sampled"] = exec_multiplier_sampled
    meta["cutting_execution_model"] = mode
    meta["cutting_num_samples"] = int(cfg.num_samples)
    meta["cutting_exec_multiplier"] = exec_multiplier
    scheduling_mode = str(cfg.scheduling_mode).strip().lower()
    if scheduling_mode not in ("multiplier_only", "fragmented", "spawn_child_jobs"):
        raise ValueError(
            "Unsupported circuit-cutting scheduling_mode "
            f"'{cfg.scheduling_mode}'"
        )
    if normalize_variant(cfg.variant) == "wire_cutting_qpd":
        fragment_qubits = max(1, int(math.ceil(float(job.dqc_logical_qubits) / float(max(1, cuts + 1)))))
    elif normalize_variant(cfg.variant) == "gate_cutting_qpd":
        fragment_qubits = max(1, int(job.dqc_logical_qubits))
    else:
        fragment_qubits = max(1, min(int(job.dqc_logical_qubits), int(cfg.max_subcircuit_qubits)))
    depth = int(job.dqc_depth or 0)
    if depth <= 0:
        depth = 1
    if normalize_variant(cfg.variant) == "gate_cutting_qpd":
        fragment_depth = max(1, int(math.ceil(float(depth) / float(max(1, cuts + 1)))))
    else:
        fragment_depth = max(1, min(depth, int(cfg.max_subcircuit_depth)))
    worker_floor = max(1, int(cfg.reconstruction_workers)) if cfg.distributed_reconstruction else 1
    scheduler_fragments = max(
        1,
        min(
            int(cfg.max_scheduler_fragments),
            max(worker_floor, int(fragments), int(math.ceil(exec_multiplier))),
        ),
    )
    meta["cutting_scheduling_mode"] = scheduling_mode
    meta["cutting_fragment_qubits"] = fragment_qubits
    meta["cutting_fragment_depth"] = fragment_depth
    meta["cutting_scheduler_fragments"] = scheduler_fragments
    meta["cutting_shot_allocation_strategy"] = shot_strategy
    meta["cutting_cut_search_timeout_s"] = max(0.0, float(cfg.cut_search_timeout_s))
    meta["cutting_max_backjumps"] = max(0, int(cfg.max_backjumps))
    meta["cutting_gate_lo"] = bool(cfg.gate_lo)
    meta["cutting_wire_lo"] = bool(cfg.wire_lo)
    meta["cutting_distributed_reconstruction"] = bool(cfg.distributed_reconstruction)
    meta["cutting_reconstruction_workers"] = max(1, int(cfg.reconstruction_workers))
    meta["cutting_fanin_tree_depth"] = max(0, int(cfg.fanin_tree_depth))
    meta["cutting_fragment_heterogeneity"] = max(0.0, float(cfg.fragment_heterogeneity))
    meta["cutting_fidelity_budget"] = max(0.0, float(cfg.fidelity_budget))
    meta["cutting_qaoa_sampling_mode"] = bool(cfg.qaoa_sampling_mode)
    meta["cutting_hardware_cap_active"] = bool(
        (cfg.hardware_max_qubits > 0 and fragment_qubits <= int(cfg.hardware_max_qubits))
        or (cfg.hardware_max_depth > 0 and fragment_depth <= int(cfg.hardware_max_depth))
    )
    if normalize_variant(cfg.variant) == "dynamic_cut_selection":
        q = max(1, int(job.dqc_logical_qubits))
        target_q = max(1, int(cfg.max_subcircuit_qubits))
        depth = int(job.dqc_depth or 0)
        if depth <= 0 and cfg.depth_fallback_gate_us > 0.0 and float(job.dqc_circuit_len_us) > 0.0:
            depth = max(1, math.ceil(float(job.dqc_circuit_len_us) / float(cfg.depth_fallback_gate_us)))
        target_depth = max(1, int(cfg.max_subcircuit_depth))
        meta["cutting_dynamic_qubit_ratio"] = float(q) / float(target_q)
        meta["cutting_dynamic_depth_ratio"] = float(max(1, depth)) / float(target_depth)
    if "cutting_prepared" not in meta:
        meta["cutting_prepared"] = False
    if "cutting_pre_runs" not in meta:
        meta["cutting_pre_runs"] = 0
    if "cutting_post_runs" not in meta:
        meta["cutting_post_runs"] = 0


def needs_pre(job: JobSpec, cfg: CircuitCuttingConfig) -> bool:
    if not cfg.enabled:
        return False
    ensure_cutting_state(job, cfg)
    if cfg.precompute_once:
        return not bool(job.meta.get("cutting_prepared", False))
    return True


def mark_prepared(job: JobSpec, cfg: CircuitCuttingConfig) -> None:
    if not cfg.enabled:
        return
    ensure_cutting_state(job, cfg)
    job.meta["cutting_prepared"] = True
    job.meta["cutting_pre_runs"] = int(job.meta.get("cutting_pre_runs", 0)) + 1


def mark_post_completed(job: JobSpec, cfg: CircuitCuttingConfig) -> None:
    if not cfg.enabled:
        return
    ensure_cutting_state(job, cfg)
    job.meta["cutting_post_runs"] = int(job.meta.get("cutting_post_runs", 0)) + 1


def exec_multiplier(job: JobSpec, cfg: CircuitCuttingConfig) -> float:
    if not cfg.enabled:
        return 1.0
    ensure_cutting_state(job, cfg)
    return max(1.0, float(job.meta.get("cutting_exec_multiplier", 1.0)))


def scheduling_mode(job: JobSpec, cfg: CircuitCuttingConfig) -> str:
    if not cfg.enabled:
        return "multiplier_only"
    ensure_cutting_state(job, cfg)
    return str(job.meta.get("cutting_scheduling_mode", "multiplier_only"))


def fragment_qubits(job: JobSpec, cfg: CircuitCuttingConfig) -> int:
    if not cfg.enabled:
        return max(1, int(job.dqc_logical_qubits))
    ensure_cutting_state(job, cfg)
    return max(1, int(job.meta.get("cutting_fragment_qubits", job.dqc_logical_qubits)))


def fragment_depth(job: JobSpec, cfg: CircuitCuttingConfig) -> int:
    if not cfg.enabled:
        return max(1, int(job.dqc_depth or 1))
    ensure_cutting_state(job, cfg)
    return max(1, int(job.meta.get("cutting_fragment_depth", int(job.dqc_depth or 1))))


def scheduler_fragments(job: JobSpec, cfg: CircuitCuttingConfig) -> int:
    if not cfg.enabled:
        return 1
    ensure_cutting_state(job, cfg)
    return max(1, int(job.meta.get("cutting_scheduler_fragments", 1)))


def stage_time_s(job: JobSpec, cfg: CircuitCuttingConfig, stage: Stage) -> float:
    ensure_cutting_state(job, cfg)
    prof = variant_profile(cfg.variant)
    cuts = int(job.meta.get("cutting_cuts", 1))
    fragments = int(job.meta.get("cutting_fragment_count", prof.base_fragment_count))
    if stage == "CUT_SELECT":
        base = prof.select_s if cfg.select_s is None else float(cfg.select_s)
        search = max(0.0, float(cfg.cut_search_timeout_s))
        backjump_factor = 1.0 + min(1.0, max(0, int(cfg.max_backjumps)) / 128.0)
        return max(0.0, base + cuts * cfg.select_s_per_cut * backjump_factor + search)
    if stage == "CUT_METADATA_TX":
        return 0.0
    if stage == "CUT_PREPARE":
        base = prof.prepare_s if cfg.prepare_s is None else float(cfg.prepare_s)
        return max(0.0, base + fragments * cfg.prepare_s_per_fragment)
    if stage == "CUT_RESULT_TX":
        return 0.0
    if stage == "CUT_RECONSTRUCT":
        base = prof.reconstruct_s if cfg.reconstruct_s is None else float(cfg.reconstruct_s)
        workers = max(1, int(cfg.reconstruction_workers))
        parallel_factor = math.sqrt(float(workers)) if cfg.distributed_reconstruction else 1.0
        fanin = max(0, int(cfg.fanin_tree_depth))
        fanin_cost = 1.0 + 0.08 * float(fanin)
        heterogeneity = 1.0 + max(0.0, float(cfg.fragment_heterogeneity))
        return max(
            0.0,
            base + (fragments * cfg.reconstruct_s_per_fragment * heterogeneity * fanin_cost) / parallel_factor,
        )
    raise ValueError(f"Unknown circuit-cutting stage {stage}")


def payload_bytes(job: JobSpec, cfg: CircuitCuttingConfig, stage: Stage) -> int:
    ensure_cutting_state(job, cfg)
    prof = variant_profile(cfg.variant)
    cuts = int(job.meta.get("cutting_cuts", 0))
    fragments = int(job.meta.get("cutting_fragment_count", prof.base_fragment_count))
    scheduler_n = max(1, int(job.meta.get("cutting_scheduler_fragments", fragments)))
    fragment_q = max(1, int(job.meta.get("cutting_fragment_qubits", job.dqc_logical_qubits)))
    fragment_d = max(1, int(job.meta.get("cutting_fragment_depth", int(job.dqc_depth or 1))))
    params = max(0, int(job.param_count or 0))
    program_bytes = max(
        24_000,
        min(
            max(int(job.dqc_in_bytes), 0) // 4,
            512_000,
        ),
    )
    structural_program_bytes = (
        64.0 * fragment_q
        + 12.0 * fragment_d
        + 20.0 * params
        + 48.0 * max(1, int(job.dqc_num_circuits))
    )
    if stage == "CUT_METADATA_TX":
        if cfg.metadata_bytes is not None:
            return max(0, int(cfg.metadata_bytes))
        replicated_program = program_bytes * (1.0 + 0.18 * max(0, fragments - 1))
        descriptor_bytes = fragments * (160.0 * fragment_q + 8.0 * fragment_d + 24.0 * params)
        planner_bytes = 1_024.0 * cuts + 768.0 * fragments + 256.0 * scheduler_n
        if cfg.gate_lo or cfg.wire_lo:
            planner_bytes *= 1.2
        payload = (
            float(prof.metadata_bytes)
            + replicated_program
            + descriptor_bytes
            + planner_bytes
            + 0.65 * structural_program_bytes * fragments
        )
        return max(0, int(round(payload)))
    if stage == "CUT_RESULT_TX":
        if cfg.result_bytes is not None:
            return max(0, int(cfg.result_bytes))
        base_result = max(float(prof.result_bytes), 0.40 * float(max(0, int(job.dqc_out_bytes))))
        if str(job.meta.get("cutting_execution_model", "sampled_qpd")) == "sampled_qpd":
            sample_factor = 1.0 + min(1.5, math.log2(max(2, int(cfg.num_samples))) / 8.0)
        else:
            exact_mult = max(1.0, float(job.meta.get("cutting_exec_multiplier_exact", 1.0)))
            sample_factor = 1.0 + min(1.5, math.log2(exact_mult + 1.0) / 6.0)
        fragment_factor = min(2.2, 0.55 + 0.10 * fragments + 0.06 * scheduler_n)
        stats_bytes = fragments * (128.0 * fragment_q + 12.0 * fragment_d + 16.0 * params)
        distributed_factor = 1.0
        if cfg.distributed_reconstruction:
            distributed_factor += min(0.6, math.log2(max(2, int(cfg.reconstruction_workers))) / 10.0)
        if str(job.meta.get("cutting_shot_allocation_strategy", "uniform")) != "uniform":
            sample_factor *= 1.08
        payload = float(prof.result_bytes) + base_result * fragment_factor * sample_factor * distributed_factor + stats_bytes
        return max(0, int(round(payload)))
    return 0


def validate_cutting_config(cfg: CircuitCuttingConfig) -> None:
    normalize_variant(cfg.variant)
    if cfg.optimizer_device not in ("CPU", "GPU"):
        raise ValueError("Circuit-cutting optimizer_device must be CPU or GPU")
    if cfg.reconstruction_device not in ("CPU", "GPU"):
        raise ValueError("Circuit-cutting reconstruction_device must be CPU or GPU")
    if cfg.max_subcircuit_qubits <= 0:
        raise ValueError("Circuit-cutting max_subcircuit_qubits must be > 0")
    if cfg.max_subcircuit_depth <= 0:
        raise ValueError("Circuit-cutting max_subcircuit_depth must be > 0")
    if cfg.max_sampling_overhead < 1.0:
        raise ValueError("Circuit-cutting max_sampling_overhead must be >= 1")
    if cfg.max_exec_multiplier < 1.0:
        raise ValueError("Circuit-cutting max_exec_multiplier must be >= 1")
    if cfg.overhead_power <= 0.0:
        raise ValueError("Circuit-cutting overhead_power must be > 0")
    mode = str(cfg.execution_model).strip().lower()
    if mode not in ("exact_qpd", "sampled_qpd"):
        raise ValueError("Circuit-cutting execution_model must be exact_qpd or sampled_qpd")
    scheduling = str(cfg.scheduling_mode).strip().lower()
    if scheduling not in ("multiplier_only", "fragmented", "spawn_child_jobs"):
        raise ValueError(
            "Circuit-cutting scheduling_mode must be multiplier_only, fragmented, or spawn_child_jobs"
        )
    if int(cfg.num_samples) <= 0:
        raise ValueError("Circuit-cutting num_samples must be >= 1")
    if int(cfg.max_scheduler_fragments) <= 0:
        raise ValueError("Circuit-cutting max_scheduler_fragments must be >= 1")
    if cfg.depth_fallback_gate_us <= 0.0:
        raise ValueError("Circuit-cutting depth_fallback_gate_us must be > 0")
    if cfg.dynamic_max_cuts < 1:
        raise ValueError("Circuit-cutting dynamic_max_cuts must be >= 1")
    if cfg.dynamic_min_cuts < 0:
        raise ValueError("Circuit-cutting dynamic_min_cuts must be >= 0")
    if cfg.dynamic_min_cuts > cfg.dynamic_max_cuts:
        raise ValueError("Circuit-cutting dynamic_min_cuts must be <= dynamic_max_cuts")
    if cfg.dynamic_interaction_weight < 0.0:
        raise ValueError("Circuit-cutting dynamic_interaction_weight must be >= 0")
    if cfg.qpd_gamma < 0.0:
        raise ValueError("Circuit-cutting qpd_gamma must be >= 0")
    if cfg.max_gamma < 0.0:
        raise ValueError("Circuit-cutting max_gamma must be >= 0")
    if cfg.cut_search_timeout_s < 0.0:
        raise ValueError("Circuit-cutting cut_search_timeout_s must be >= 0")
    if int(cfg.max_backjumps) < 0:
        raise ValueError("Circuit-cutting max_backjumps must be >= 0")
    if int(cfg.reconstruction_workers) <= 0:
        raise ValueError("Circuit-cutting reconstruction_workers must be >= 1")
    if int(cfg.fanin_tree_depth) < 0:
        raise ValueError("Circuit-cutting fanin_tree_depth must be >= 0")
    if cfg.shuffle_bandwidth_Bps < 0.0:
        raise ValueError("Circuit-cutting shuffle_bandwidth_Bps must be >= 0")
    if cfg.fragment_heterogeneity < 0.0:
        raise ValueError("Circuit-cutting fragment_heterogeneity must be >= 0")
    if int(cfg.hardware_max_qubits) < 0 or int(cfg.hardware_max_depth) < 0:
        raise ValueError("Circuit-cutting hardware caps must be >= 0")
    if cfg.fidelity_budget < 0.0:
        raise ValueError("Circuit-cutting fidelity_budget must be >= 0")
    if str(cfg.shot_allocation_strategy).strip().lower() not in ("uniform", "variance", "qpd_weighted"):
        raise ValueError("Circuit-cutting shot_allocation_strategy must be uniform, variance, or qpd_weighted")


__all__ = [
    "CUT_POST_STAGES",
    "CUT_PRE_STAGES",
    "CUTTING_STAGES",
    "CircuitCuttingConfig",
    "cutting_next_post_stage",
    "cutting_next_pre_stage",
    "ensure_cutting_state",
    "exec_multiplier",
    "fragment_depth",
    "fragment_qubits",
    "mark_post_completed",
    "mark_prepared",
    "needs_pre",
    "payload_bytes",
    "scheduler_fragments",
    "scheduling_mode",
    "stage_time_s",
    "validate_cutting_config",
    "variant_profile",
]
