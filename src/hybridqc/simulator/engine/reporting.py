"""Shared reporting math for HCU simulator summaries."""

from __future__ import annotations

import statistics
from typing import Dict, List, Sequence, Tuple


def quantile(xs: Sequence[float], p: float) -> float:
    if not xs:
        return 0.0
    ys = sorted(float(x) for x in xs)
    idx = int(max(0.0, min(1.0, p)) * (len(ys) - 1))
    return ys[idx]


def qstats(xs: Sequence[float]) -> Dict[str, float]:
    if not xs:
        return {"n": 0}
    ys = sorted(float(x) for x in xs)
    return {
        "n": len(ys),
        "mean": statistics.fmean(ys),
        "p50": quantile(ys, 0.50),
        "p95": quantile(ys, 0.95),
        "p99": quantile(ys, 0.99),
    }


def merge_intervals(intervals: Sequence[Tuple[float, float]]) -> List[Tuple[float, float]]:
    if not intervals:
        return []
    ordered = sorted(intervals, key=lambda x: (x[0], x[1]))
    merged: List[Tuple[float, float]] = [ordered[0]]
    for s, e in ordered[1:]:
        ls, le = merged[-1]
        if s <= le:
            merged[-1] = (ls, max(le, e))
        else:
            merged.append((s, e))
    return merged


def interval_total(merged: Sequence[Tuple[float, float]]) -> float:
    return sum(max(0.0, e - s) for s, e in merged)


def interval_overlap(
    a: Sequence[Tuple[float, float]],
    b: Sequence[Tuple[float, float]],
) -> float:
    i = 0
    j = 0
    overlap = 0.0
    while i < len(a) and j < len(b):
        s1, e1 = a[i]
        s2, e2 = b[j]
        left = max(s1, s2)
        right = min(e1, e2)
        if right > left:
            overlap += right - left
        if e1 <= e2:
            i += 1
        else:
            j += 1
    return overlap


__all__ = ["interval_overlap", "interval_total", "merge_intervals", "qstats", "quantile"]
