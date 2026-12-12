"""Cloud task scheduling QUBO/BQM builder."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Dict, Tuple

import dimod
import numpy as np


@dataclass
class CloudSchedulingSpec:
    tasks: int = 6
    machines: int = 3
    cpu_req: np.ndarray | None = None  # shape (tasks,)
    ram_req: np.ndarray | None = None  # shape (tasks,)
    cpu_cap: np.ndarray | None = None  # shape (machines,)
    ram_cap: np.ndarray | None = None  # shape (machines,)
    makespan_weight: float = 1.0
    capacity_penalty: float = 5.0


def random_cloud_instance(tasks: int = 6, machines: int = 3, seed: int | None = None) -> CloudSchedulingSpec:
    rng = np.random.default_rng(seed)
    cpu_req = rng.uniform(0.5, 2.0, size=tasks)
    ram_req = rng.uniform(0.5, 2.0, size=tasks)
    cpu_cap = rng.uniform(3.0, 5.0, size=machines)
    ram_cap = rng.uniform(3.0, 5.0, size=machines)
    return CloudSchedulingSpec(tasks=tasks, machines=machines, cpu_req=cpu_req, ram_req=ram_req, cpu_cap=cpu_cap, ram_cap=ram_cap)


def build_cloud_scheduling_bqm(spec: CloudSchedulingSpec) -> dimod.BinaryQuadraticModel:
    T = spec.tasks
    M = spec.machines
    cpu_req = spec.cpu_req if spec.cpu_req is not None else np.ones(T)
    ram_req = spec.ram_req if spec.ram_req is not None else np.ones(T)
    cpu_cap = spec.cpu_cap if spec.cpu_cap is not None else np.ones(M) * 4.0
    ram_cap = spec.ram_cap if spec.ram_cap is not None else np.ones(M) * 4.0

    lin: Dict[Tuple[int, int], float] = {}
    quad: Dict[Tuple[Tuple[int, int], Tuple[int, int]], float] = {}
    offset = 0.0

    def add_q(u, v, coeff):
        if u > v:
            u, v = v, u
        quad[(u, v)] = quad.get((u, v), 0.0) + coeff

    # Each task assigned to exactly one machine
    for t in range(T):
        for m in range(M):
            lin[(t, m)] = lin.get((t, m), 0.0) + spec.capacity_penalty
        for m1 in range(M):
            for m2 in range(m1 + 1, M):
                add_q((t, m1), (t, m2), 2.0 * spec.capacity_penalty)
        offset += spec.capacity_penalty

    # Capacity constraints per machine (cpu + ram)
    for m in range(M):
        offset += spec.capacity_penalty * ((cpu_cap[m] + ram_cap[m]) ** 2)
        for t in range(T):
            demand = cpu_req[t] + ram_req[t]
            lin[(t, m)] += spec.capacity_penalty * (demand ** 2)
            lin[(t, m)] += -2.0 * spec.capacity_penalty * (cpu_cap[m] + ram_cap[m]) * demand
        for t1 in range(T):
            for t2 in range(t1 + 1, T):
                demand = (cpu_req[t1] + ram_req[t1]) * (cpu_req[t2] + ram_req[t2])
                add_q((t1, m), (t2, m), 2.0 * spec.capacity_penalty * demand)

    bqm = dimod.BinaryQuadraticModel({}, {}, offset, dimod.BINARY)
    for var, coeff in lin.items():
        bqm.add_variable(var, coeff)
    for (u, v), coeff in quad.items():
        bqm.add_interaction(u, v, coeff)
    return bqm


__all__ = ["CloudSchedulingSpec", "random_cloud_instance", "build_cloud_scheduling_bqm"]
