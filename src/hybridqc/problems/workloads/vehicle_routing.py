"""Vehicle routing (VRP) QUBO/BQM builder."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Dict, Tuple

import dimod
import numpy as np


@dataclass
class VehicleRoutingSpec:
    customers: int = 6
    vehicles: int = 2
    capacity: int = 10
    demand: np.ndarray | None = None  # shape (customers,)
    distance: np.ndarray | None = None  # shape (customers, customers)
    assignment_penalty: float = 5.0
    capacity_penalty: float = 5.0


def random_vrp_instance(customers: int = 6, vehicles: int = 2, seed: int | None = None) -> VehicleRoutingSpec:
    rng = np.random.default_rng(seed)
    demand = rng.integers(1, 5, size=customers)
    coords = rng.uniform(0, 1, size=(customers, 2))
    dist = np.linalg.norm(coords[:, None, :] - coords[None, :, :], axis=-1)
    return VehicleRoutingSpec(customers=customers, vehicles=vehicles, demand=demand, distance=dist)


def build_vrp_bqm(spec: VehicleRoutingSpec) -> dimod.BinaryQuadraticModel:
    N = spec.customers
    V = spec.vehicles
    demand = spec.demand if spec.demand is not None else np.ones(N, dtype=int)
    distance = spec.distance if spec.distance is not None else np.eye(N)
    lin: Dict[Tuple[int, int], float] = {}
    quad: Dict[Tuple[Tuple[int, int], Tuple[int, int]], float] = {}
    offset = 0.0

    def add_q(u, v, coeff):
        if u > v:
            u, v = v, u
        quad[(u, v)] = quad.get((u, v), 0.0) + coeff

    # Each customer assigned to exactly one vehicle
    for i in range(N):
        for v in range(V):
            lin[(i, v)] = lin.get((i, v), 0.0) + spec.assignment_penalty
        for vehicle_a in range(V):
            for vehicle_b in range(vehicle_a + 1, V):
                add_q((i, vehicle_a), (i, vehicle_b), 2.0 * spec.assignment_penalty)
        offset += spec.assignment_penalty

    # Capacity penalty per vehicle
    for v in range(V):
        offset += spec.capacity_penalty * (spec.capacity ** 2)
        for i in range(N):
            lin[(i, v)] += spec.capacity_penalty * (demand[i] ** 2)
            lin[(i, v)] += -2.0 * spec.capacity_penalty * spec.capacity * demand[i]
        for i in range(N):
            for j in range(i + 1, N):
                add_q((i, v), (j, v), 2.0 * spec.capacity_penalty * demand[i] * demand[j])

    # Distance cost
    for i in range(N):
        for j in range(i + 1, N):
            for v in range(V):
                add_q((i, v), (j, v), distance[i, j])

    bqm = dimod.BinaryQuadraticModel({}, {}, offset, dimod.BINARY)
    for var, coeff in lin.items():
        bqm.add_variable(var, coeff)
    for (u, v), coeff in quad.items():
        bqm.add_interaction(u, v, coeff)
    return bqm


__all__ = ["VehicleRoutingSpec", "random_vrp_instance", "build_vrp_bqm"]
