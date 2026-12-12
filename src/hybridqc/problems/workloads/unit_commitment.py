"""Simplified stochastic unit commitment QUBO/BQM builder."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Dict, Tuple

import dimod
import numpy as np


@dataclass
class UnitCommitmentSpec:
    generators: int = 6
    periods: int = 8
    demand_profile: np.ndarray | None = None  # shape (periods,)
    capacity: np.ndarray | None = None  # shape (generators,)
    cost: np.ndarray | None = None  # shape (generators,)
    reserve_fraction: float = 0.1
    demand_penalty: float = 5.0
    reserve_penalty: float = 2.0


def random_unit_commitment(
    generators: int = 6,
    periods: int = 8,
    seed: int | None = None,
) -> UnitCommitmentSpec:
    rng = np.random.default_rng(seed)
    capacity = rng.uniform(5.0, 15.0, size=generators)
    cost = rng.uniform(1.0, 4.0, size=generators)
    demand = rng.uniform(0.4, 0.7, size=periods) * capacity.sum() / periods
    return UnitCommitmentSpec(
        generators=generators,
        periods=periods,
        demand_profile=demand,
        capacity=capacity,
        cost=cost,
    )


def build_unit_commitment_bqm(spec: UnitCommitmentSpec) -> dimod.BinaryQuadraticModel:
    G = spec.generators
    T = spec.periods
    demand = spec.demand_profile if spec.demand_profile is not None else np.ones(T) * 10.0
    cap = spec.capacity if spec.capacity is not None else np.ones(G) * 10.0
    cost = spec.cost if spec.cost is not None else np.ones(G)
    reserve_target = demand * (1.0 + spec.reserve_fraction)

    lin: Dict[Tuple[int, int], float] = {}
    quad: Dict[Tuple[Tuple[int, int], Tuple[int, int]], float] = {}
    offset = 0.0

    for g in range(G):
        for t in range(T):
            lin[(g, t)] = lin.get((g, t), 0.0) + float(cost[g])

    def add_quadratic(u, v, coeff):
        if u > v:
            u, v = v, u
        quad[(u, v)] = quad.get((u, v), 0.0) + coeff

    for t in range(T):
        # Penalize shortfall against demand
        for g in range(G):
            lin[(g, t)] += spec.demand_penalty * (cap[g] ** 2)
        # Cross terms to encourage meeting demand
        for g in range(G):
            for h in range(g + 1, G):
                add_quadratic((g, t), (h, t), -2.0 * spec.demand_penalty * cap[g] * cap[h])
        offset += spec.demand_penalty * (demand[t] ** 2)
        for g in range(G):
            lin[(g, t)] += -2.0 * spec.demand_penalty * demand[t] * cap[g]
        # Reserve constraint
        offset += spec.reserve_penalty * (reserve_target[t] ** 2)
        for g in range(G):
            lin[(g, t)] += -2.0 * spec.reserve_penalty * reserve_target[t] * cap[g]
        for g in range(G):
            lin[(g, t)] += spec.reserve_penalty * (cap[g] ** 2)
        for g in range(G):
            for h in range(g + 1, G):
                add_quadratic((g, t), (h, t), 2.0 * spec.reserve_penalty * cap[g] * cap[h])

    bqm = dimod.BinaryQuadraticModel({}, {}, offset, dimod.BINARY)
    for (g, t), coeff in lin.items():
        bqm.add_variable((g, t), coeff)
    for (u, v), coeff in quad.items():
        bqm.add_interaction(u, v, coeff)
    return bqm


__all__ = ["UnitCommitmentSpec", "random_unit_commitment", "build_unit_commitment_bqm"]
