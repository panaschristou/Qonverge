"""Subroutine lowering helpers for native jobs."""

from __future__ import annotations

from typing import Any

from hybridqc.modeling.workload import JobSpec


def track_payload(job: JobSpec, label: str, bytes_payload: int) -> None:
    from .lowering.common import _track_payload

    _track_payload(job, label, bytes_payload)


def route_meta_for_stage(**kwargs: Any) -> dict[str, Any] | None:
    from .lowering.common import _route_meta_for_stage

    return _route_meta_for_stage(**kwargs)


__all__ = ["route_meta_for_stage", "track_payload"]
