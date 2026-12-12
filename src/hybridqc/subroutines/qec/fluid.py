"""Aggregate fluid and staged-queue timing formulas for QEC."""

from __future__ import annotations

import math
from typing import Dict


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
