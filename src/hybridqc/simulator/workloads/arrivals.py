"""Arrival process helpers for graph simulations."""

from __future__ import annotations

from dataclasses import dataclass
from typing import List

import math
import random


def generate_poisson_arrivals(
    rng: random.Random, horizon_s: float, rate_per_s: float
) -> List[float]:
    t = 0.0
    out: List[float] = []
    while t < horizon_s:
        u = max(1e-12, rng.random())
        dt = -math.log(u) / max(1e-12, rate_per_s)
        t += dt
        if t < horizon_s:
            out.append(t)
    return out


@dataclass
class MMPP2Cfg:
    lambda0: float = 0.02
    lambda1: float = 0.20
    q01: float = 0.02
    q10: float = 0.05


def generate_mmpp2_arrivals(
    rng: random.Random,
    horizon_s: float,
    cfg: MMPP2Cfg,
    start_state: int = 0,
) -> List[float]:
    t = 0.0
    state = start_state
    out: List[float] = []

    while t < horizon_s:
        q = cfg.q01 if state == 0 else cfg.q10
        u = max(1e-12, rng.random())
        dt_switch = -math.log(u) / max(1e-12, q)
        t_end = min(horizon_s, t + dt_switch)

        lam = cfg.lambda0 if state == 0 else cfg.lambda1
        if lam > 0:
            tt = t
            while True:
                u2 = max(1e-12, rng.random())
                dt = -math.log(u2) / lam
                tt += dt
                if tt >= t_end:
                    break
                out.append(tt)

        t = t_end
        if t < horizon_s:
            state = 1 - state

    return out


__all__ = [
    "MMPP2Cfg",
    "generate_mmpp2_arrivals",
    "generate_poisson_arrivals",
]
