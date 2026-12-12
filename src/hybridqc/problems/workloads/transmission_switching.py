"""Transmission switching / grid reconfiguration QUBO builder."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Dict, Tuple

import dimod
import numpy as np


@dataclass
class TransmissionSwitchingSpec:
    nodes: int = 8
    edges: int = 12
    demand: float = 10.0
    line_capacity: float = 3.0
    loss_penalty: float = 1.0
    flow_penalty: float = 5.0


def random_transmission_switching(
    nodes: int = 8,
    edges: int = 12,
    seed: int | None = None,
) -> TransmissionSwitchingSpec:
    rng = np.random.default_rng(seed)
    demand = rng.uniform(8.0, 12.0)
    line_capacity = rng.uniform(2.0, 4.0)
    return TransmissionSwitchingSpec(
        nodes=nodes,
        edges=edges,
        demand=demand,
        line_capacity=line_capacity,
    )


def build_transmission_switching_bqm(spec: TransmissionSwitchingSpec) -> dimod.BinaryQuadraticModel:
    # Variables: one per line (edge) indicating kept/closed (1) or opened (0)
    n_edges = spec.edges
    lin: Dict[int, float] = {}
    quad: Dict[Tuple[int, int], float] = {}
    offset = 0.0

    for e in range(n_edges):
        lin[e] = lin.get(e, 0.0) + spec.loss_penalty  # simple loss surrogate

    # Demand vs flow: approximate by counting active edges
    offset += spec.flow_penalty * (spec.demand ** 2)
    for e in range(n_edges):
        lin[e] += spec.flow_penalty * (spec.line_capacity ** 2)
        lin[e] += -2.0 * spec.flow_penalty * spec.demand * spec.line_capacity
    for e in range(n_edges):
        for f in range(e + 1, n_edges):
            quad[(e, f)] = quad.get((e, f), 0.0) + 2.0 * spec.flow_penalty * (spec.line_capacity ** 2)

    bqm = dimod.BinaryQuadraticModel({}, {}, offset, dimod.BINARY)
    for v, coeff in lin.items():
        bqm.add_variable(v, coeff)
    for (u, v), coeff in quad.items():
        bqm.add_interaction(u, v, coeff)
    return bqm


__all__ = [
    "TransmissionSwitchingSpec",
    "random_transmission_switching",
    "build_transmission_switching_bqm",
]
