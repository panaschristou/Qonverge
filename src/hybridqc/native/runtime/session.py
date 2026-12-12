"""Stateful Python facade for exact native execution sessions."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from types import MappingProxyType
from typing import Protocol, cast

from ..schema import (
    NativeConfig,
    NativeJobSpec,
    NativeSummary,
    ObservationMetrics,
    ObservationRange,
    ObservationSnapshot,
    ObservationTarget,
    SessionStep,
    SessionStop,
)
from .loader import require_native_module
from .preparation import NativePreparedInputs, prepare_inputs
from .results import summary_from_object


class _NativePreparedSessionHandle(Protocol):
    def start(self) -> object: ...


class _NativeSessionHandle(Protocol):
    def step(self) -> object: ...

    def resume(self) -> object: ...

    def advance_until(self, target: dict[str, object]) -> object: ...

    def snapshot(self) -> object: ...

    def finish(self) -> object: ...

    def archive(self) -> object: ...


class _NativeArchiveHandle(Protocol):
    terminal_boundary_ordinal: int

    def state_at(self, target: dict[str, object]) -> object: ...

    def metrics_between(
        self,
        start: dict[str, object],
        end: dict[str, object],
    ) -> object: ...

    def trace_between(
        self,
        start: dict[str, object],
        end: dict[str, object],
    ) -> object: ...


def _result_mapping(value: object, label: str) -> Mapping[str, object]:
    if not isinstance(value, Mapping):
        raise TypeError(f"native {label} must return a mapping")
    return cast(Mapping[str, object], value)


class NativeSimulationSession:
    """One live Rust scheduler session with exact, immutable observations."""

    __slots__ = ("_handle",)

    def __init__(self, handle: object) -> None:
        self._handle = cast(_NativeSessionHandle, handle)

    def step(self) -> SessionStep:
        return SessionStep.from_dict(_result_mapping(self._handle.step(), "session step"))

    def resume(self) -> SessionStep:
        return SessionStep.from_dict(_result_mapping(self._handle.resume(), "session resume"))

    def advance_until(self, target: ObservationTarget) -> SessionStop:
        if not isinstance(target, ObservationTarget):
            raise TypeError("target must be an ObservationTarget")
        return SessionStop.from_dict(
            _result_mapping(
                self._handle.advance_until(target.to_dict()),
                "session stop",
            )
        )

    def snapshot(self) -> ObservationSnapshot:
        return ObservationSnapshot.from_dict(
            _result_mapping(self._handle.snapshot(), "observation snapshot")
        )

    def finish(self) -> NativeSummary:
        return summary_from_object(self._handle.finish())

    def archive(self) -> NativeObservationArchive:
        return NativeObservationArchive(self._handle.archive())


class NativeObservationArchive:
    """Bounded exact post-run replay with immutable query results."""

    __slots__ = ("_handle",)

    def __init__(self, handle: object) -> None:
        self._handle = cast(_NativeArchiveHandle, handle)

    @property
    def terminal_boundary_ordinal(self) -> int:
        return int(self._handle.terminal_boundary_ordinal)

    def state_at(self, target: ObservationTarget) -> ObservationSnapshot:
        if not isinstance(target, ObservationTarget):
            raise TypeError("target must be an ObservationTarget")
        return ObservationSnapshot.from_dict(
            _result_mapping(
                self._handle.state_at(target.to_dict()),
                "archived observation",
            )
        )

    def metrics_between(self, range_: ObservationRange) -> ObservationMetrics:
        if not isinstance(range_, ObservationRange):
            raise TypeError("range_ must be an ObservationRange")
        return ObservationMetrics.from_dict(
            _result_mapping(
                self._handle.metrics_between(
                    range_.start.to_dict(),
                    range_.end.to_dict(),
                ),
                "observation metrics",
            )
        )

    def trace_between(
        self,
        range_: ObservationRange,
    ) -> tuple[Mapping[str, object], ...]:
        if not isinstance(range_, ObservationRange):
            raise TypeError("range_ must be an ObservationRange")
        value = self._handle.trace_between(
            range_.start.to_dict(),
            range_.end.to_dict(),
        )
        if not isinstance(value, (list, tuple)):
            raise TypeError("native observation trace must return an array")
        return tuple(
            MappingProxyType(dict(_result_mapping(row, "observation trace row")))
            for row in value
        )


def prepare_session(
    config: NativeConfig,
    jobs: Iterable[NativeJobSpec],
    *,
    prepared_inputs: NativePreparedInputs | None = None,
) -> NativeSimulationSession:
    """Prepare and start one live native session without rebuilding between calls."""

    require_native_module()
    job_list = list(jobs)
    prepared = prepared_inputs or prepare_inputs(config, job_list)
    handle = prepared.rust_handle
    if handle is None or not hasattr(handle, "start"):
        raise RuntimeError(
            "The compiled native extension does not provide stateful session execution"
        )
    started = cast(_NativePreparedSessionHandle, handle).start()
    return NativeSimulationSession(started)


__all__ = ["NativeObservationArchive", "NativeSimulationSession", "prepare_session"]
