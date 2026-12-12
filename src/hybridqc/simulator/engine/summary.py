"""Report summarization entry points for HCU simulation outputs."""

from __future__ import annotations

from typing import Any, Dict, List

from .reporting import qstats


def quantiles(xs: List[float]) -> Dict[str, float]:
    return qstats(xs)


def summarize_report(rep: Dict[str, Any]) -> Dict[str, Any]:
    # The implementation still lives in engine while the reporting surface is
    # being split out; callers should import from this module going forward.
    from hybridqc.simulator.engine import summarize_report as _engine_summarize_report

    return _engine_summarize_report(rep)


__all__ = ["quantiles", "summarize_report"]
