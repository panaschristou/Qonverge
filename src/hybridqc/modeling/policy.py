"""Neutral policy contract needed while lowering executable stage work."""

from __future__ import annotations

from typing import Any, Protocol

from .workload import JobSpec, Stage


class ClassicalPlacementPolicy(Protocol):
    """Structural policy interface used by native stage lowering."""

    def choose_device_for_classical(
        self,
        job: JobSpec,
        stage: Stage,
        simulator: Any,
    ) -> str: ...


__all__ = ["ClassicalPlacementPolicy"]
