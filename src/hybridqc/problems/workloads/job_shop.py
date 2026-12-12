"""Job shop scheduling (JSSP) QUBO/BQM builder."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Dict, Tuple

import dimod
import numpy as np


@dataclass
class JobShopSpec:
    jobs: int = 3
    machines: int = 3
    horizon: int = 6  # discrete start times
    proc_times: np.ndarray | None = None  # shape (jobs, machines)
    tardiness_weight: float = 1.0
    capacity_penalty: float = 5.0
    precedence_penalty: float = 5.0


def random_job_shop_instance(jobs: int = 3, machines: int = 3, horizon: int = 6, seed: int | None = None) -> JobShopSpec:
    rng = np.random.default_rng(seed)
    proc = rng.integers(1, 4, size=(jobs, machines))
    return JobShopSpec(jobs=jobs, machines=machines, horizon=horizon, proc_times=proc)


def build_job_shop_bqm(spec: JobShopSpec) -> dimod.BinaryQuadraticModel:
    J, M, H = spec.jobs, spec.machines, spec.horizon
    proc = spec.proc_times if spec.proc_times is not None else np.ones((J, M), dtype=int)
    lin: Dict[Tuple[int, int, int], float] = {}
    quad: Dict[Tuple[Tuple[int, int, int], Tuple[int, int, int]], float] = {}
    offset = 0.0

    def add_q(u, v, coeff):
        if u > v:
            u, v = v, u
        quad[(u, v)] = quad.get((u, v), 0.0) + coeff

    # Each operation starts exactly once
    for j in range(J):
        for m in range(M):
            for t in range(H):
                lin[(j, m, t)] = lin.get((j, m, t), 0.0) + spec.capacity_penalty
            for t1 in range(H):
                for t2 in range(t1 + 1, H):
                    add_q((j, m, t1), (j, m, t2), 2.0 * spec.capacity_penalty)
            offset += spec.capacity_penalty

    # Machine capacity: at most one job per machine per time
    for m in range(M):
        for t in range(H):
            for j1 in range(J):
                for j2 in range(j1 + 1, J):
                    add_q((j1, m, t), (j2, m, t), spec.capacity_penalty)

    # Precedence: job operations in order
    for j in range(J):
        for m in range(M - 1):
            dur = int(proc[j, m])
            for t1 in range(H):
                for t2 in range(min(H, t1 + dur)):
                    add_q((j, m, t1), (j, m + 1, t2), spec.precedence_penalty)

    # Makespan surrogate: penalize late starts
    for j in range(J):
        for m in range(M):
            for t in range(H):
                lin[(j, m, t)] += spec.tardiness_weight * float(t)

    bqm = dimod.BinaryQuadraticModel({}, {}, offset, dimod.BINARY)
    for var, coeff in lin.items():
        bqm.add_variable(var, coeff)
    for (u, v), coeff in quad.items():
        bqm.add_interaction(u, v, coeff)
    return bqm


__all__ = ["JobShopSpec", "random_job_shop_instance", "build_job_shop_bqm"]
