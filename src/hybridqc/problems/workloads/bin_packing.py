"""Bin packing QUBO/BQM builder."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Dict, Tuple

import dimod
import numpy as np


@dataclass
class BinPackingSpec:
    items: int = 10
    bins: int = 4
    sizes: np.ndarray | None = None  # shape (items,)
    capacity: float = 10.0
    assignment_penalty: float = 5.0
    capacity_penalty: float = 5.0


def random_bin_packing_instance(items: int = 10, bins: int = 4, seed: int | None = None) -> BinPackingSpec:
    rng = np.random.default_rng(seed)
    sizes = rng.uniform(1.0, 4.0, size=items)
    capacity = float(np.mean(sizes) * (items / bins) * 1.2)
    return BinPackingSpec(items=items, bins=bins, sizes=sizes, capacity=capacity)


def build_bin_packing_bqm(spec: BinPackingSpec) -> dimod.BinaryQuadraticModel:
    I = spec.items
    B = spec.bins
    sizes = spec.sizes if spec.sizes is not None else np.ones(I)
    lin: Dict[Tuple[int, int], float] = {}
    quad: Dict[Tuple[Tuple[int, int], Tuple[int, int]], float] = {}
    offset = 0.0

    def add_q(u, v, coeff):
        if u > v:
            u, v = v, u
        quad[(u, v)] = quad.get((u, v), 0.0) + coeff

    for i in range(I):
        for b in range(B):
            lin[(i, b)] = lin.get((i, b), 0.0) + spec.assignment_penalty
        for b1 in range(B):
            for b2 in range(b1 + 1, B):
                add_q((i, b1), (i, b2), 2.0 * spec.assignment_penalty)
        offset += spec.assignment_penalty

    for b in range(B):
        offset += spec.capacity_penalty * (spec.capacity ** 2)
        for i in range(I):
            lin[(i, b)] += spec.capacity_penalty * (sizes[i] ** 2)
            lin[(i, b)] += -2.0 * spec.capacity_penalty * spec.capacity * sizes[i]
        for i in range(I):
            for j in range(i + 1, I):
                add_q((i, b), (j, b), 2.0 * spec.capacity_penalty * sizes[i] * sizes[j])

    bqm = dimod.BinaryQuadraticModel({}, {}, offset, dimod.BINARY)
    for var, coeff in lin.items():
        bqm.add_variable(var, coeff)
    for (u, v), coeff in quad.items():
        bqm.add_interaction(u, v, coeff)
    return bqm


__all__ = ["BinPackingSpec", "random_bin_packing_instance", "build_bin_packing_bqm"]
