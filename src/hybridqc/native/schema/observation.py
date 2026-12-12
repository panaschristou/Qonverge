"""Immutable schemas for exact native-session observation."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from enum import Enum
from math import isfinite
from types import MappingProxyType


class ObservationPosition(str, Enum):
    BEFORE = "before"
    AFTER = "after"


class ObservationPhase(str, Enum):
    TOPOLOGY = "topology"
    COMPLETION = "completion"
    MATERIALIZATION = "materialization"
    ARRIVAL = "arrival"
    ADMISSION = "admission"
    DISPATCH = "dispatch"
    ACCOUNTING = "accounting"


def _nonnegative_int(name: str, value: object) -> int:
    if isinstance(value, bool):
        raise TypeError(f"{name} must be an integer")
    if isinstance(value, int):
        parsed = value
    elif isinstance(value, str):
        parsed = int(value)
    else:
        raise TypeError(f"{name} must be an integer")
    if parsed < 0:
        raise ValueError(f"{name} must be nonnegative")
    return parsed


def _finite_float(name: str, value: object) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float, str)):
        raise TypeError(f"{name} must be a real number")
    parsed = float(value)
    if not isfinite(parsed):
        raise ValueError(f"{name} must be finite")
    return parsed


def _freeze(value: object) -> object:
    if isinstance(value, Mapping):
        return MappingProxyType({str(key): _freeze(item) for key, item in value.items()})
    if isinstance(value, (list, tuple)):
        return tuple(_freeze(item) for item in value)
    return value


def _thaw(value: object) -> object:
    if isinstance(value, Mapping):
        return {str(key): _thaw(item) for key, item in value.items()}
    if isinstance(value, tuple):
        return [_thaw(item) for item in value]
    return value


def _mapping(value: object, name: str) -> Mapping[str, object]:
    if not isinstance(value, Mapping):
        raise TypeError(f"{name} must be a mapping")
    frozen = _freeze(value)
    assert isinstance(frozen, Mapping)
    return frozen


def _rows(value: object, name: str) -> tuple[Mapping[str, object], ...]:
    if not isinstance(value, (list, tuple)):
        raise TypeError(f"{name} must be an array")
    return tuple(_mapping(row, f"{name} row") for row in value)


@dataclass(frozen=True)
class ObservationEventKey:
    tick: int
    phase: ObservationPhase
    sequence: int

    def __post_init__(self) -> None:
        object.__setattr__(self, "tick", _nonnegative_int("tick", self.tick))
        object.__setattr__(self, "phase", ObservationPhase(self.phase))
        object.__setattr__(self, "sequence", _nonnegative_int("sequence", self.sequence))

    def to_dict(self) -> dict[str, object]:
        return {
            "tick": str(self.tick),
            "phase": self.phase.value,
            "sequence": self.sequence,
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, object]) -> ObservationEventKey:
        return cls(
            tick=_nonnegative_int("tick", data["tick"]),
            phase=ObservationPhase(str(data["phase"])),
            sequence=_nonnegative_int("sequence", data["sequence"]),
        )


@dataclass(frozen=True)
class ObservationTarget:
    kind: str
    ordinal: int | None = None
    key: ObservationEventKey | None = None
    tick: int | None = None
    phase: ObservationPhase | None = None
    occurrence: int | None = None
    position: ObservationPosition | None = None

    def __post_init__(self) -> None:
        if self.kind == "boundary_ordinal":
            if self.ordinal is None:
                raise ValueError("boundary-ordinal target requires ordinal")
            object.__setattr__(self, "ordinal", _nonnegative_int("ordinal", self.ordinal))
            if any(
                value is not None
                for value in (self.key, self.tick, self.phase, self.occurrence, self.position)
            ):
                raise ValueError("boundary-ordinal target has incompatible fields")
            return
        if self.kind == "event":
            if not isinstance(self.key, ObservationEventKey) or self.position is None:
                raise ValueError("event target requires key and position")
            object.__setattr__(self, "position", ObservationPosition(self.position))
            if any(
                value is not None
                for value in (self.ordinal, self.tick, self.phase, self.occurrence)
            ):
                raise ValueError("event target has incompatible fields")
            return
        if self.kind == "time_phase":
            if (
                self.tick is None
                or self.phase is None
                or self.occurrence is None
                or self.position is None
            ):
                raise ValueError("time-phase target requires tick, phase, occurrence, and position")
            object.__setattr__(self, "tick", _nonnegative_int("tick", self.tick))
            object.__setattr__(self, "phase", ObservationPhase(self.phase))
            object.__setattr__(
                self,
                "occurrence",
                _nonnegative_int("occurrence", self.occurrence),
            )
            object.__setattr__(self, "position", ObservationPosition(self.position))
            if self.ordinal is not None or self.key is not None:
                raise ValueError("time-phase target has incompatible fields")
            return
        raise ValueError(f"unsupported observation target kind {self.kind!r}")

    @classmethod
    def boundary_ordinal(cls, ordinal: int) -> ObservationTarget:
        return cls(kind="boundary_ordinal", ordinal=ordinal)

    @classmethod
    def event(
        cls,
        key: ObservationEventKey,
        position: ObservationPosition = ObservationPosition.AFTER,
    ) -> ObservationTarget:
        return cls(kind="event", key=key, position=position)

    @classmethod
    def time_phase(
        cls,
        *,
        tick: int,
        phase: ObservationPhase,
        occurrence: int = 0,
        position: ObservationPosition = ObservationPosition.AFTER,
    ) -> ObservationTarget:
        return cls(
            kind="time_phase",
            tick=tick,
            phase=phase,
            occurrence=occurrence,
            position=position,
        )

    def to_dict(self) -> dict[str, object]:
        if self.kind == "boundary_ordinal":
            assert self.ordinal is not None
            return {"kind": self.kind, "ordinal": self.ordinal}
        if self.kind == "event":
            assert self.key is not None and self.position is not None
            return {
                "kind": self.kind,
                "key": self.key.to_dict(),
                "position": self.position.value,
            }
        assert (
            self.tick is not None
            and self.phase is not None
            and self.occurrence is not None
            and self.position is not None
        )
        return {
            "kind": self.kind,
            "tick": str(self.tick),
            "phase": self.phase.value,
            "occurrence": self.occurrence,
            "position": self.position.value,
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, object]) -> ObservationTarget:
        kind = str(data["kind"])
        if kind == "boundary_ordinal":
            return cls.boundary_ordinal(_nonnegative_int("ordinal", data["ordinal"]))
        if kind == "event":
            key = data["key"]
            if not isinstance(key, Mapping):
                raise TypeError("event target key must be a mapping")
            return cls.event(
                ObservationEventKey.from_dict(key),
                ObservationPosition(str(data["position"])),
            )
        if kind == "time_phase":
            return cls.time_phase(
                tick=_nonnegative_int("tick", data["tick"]),
                phase=ObservationPhase(str(data["phase"])),
                occurrence=_nonnegative_int("occurrence", data["occurrence"]),
                position=ObservationPosition(str(data["position"])),
            )
        raise ValueError(f"unsupported observation target kind {kind!r}")


@dataclass(frozen=True)
class ObservationRange:
    start: ObservationTarget
    end: ObservationTarget

    def __post_init__(self) -> None:
        if not isinstance(self.start, ObservationTarget):
            raise TypeError("observation range start must be an ObservationTarget")
        if not isinstance(self.end, ObservationTarget):
            raise TypeError("observation range end must be an ObservationTarget")

    @classmethod
    def boundaries(cls, start: int, end: int) -> ObservationRange:
        return cls(
            start=ObservationTarget.boundary_ordinal(start),
            end=ObservationTarget.boundary_ordinal(end),
        )


@dataclass(frozen=True)
class ObservationMetrics:
    schema: str
    start_boundary_ordinal: int
    end_boundary_ordinal: int
    accounting: Mapping[str, object]

    @classmethod
    def from_dict(cls, data: Mapping[str, object]) -> ObservationMetrics:
        return cls(
            schema=str(data["schema"]),
            start_boundary_ordinal=_nonnegative_int(
                "start_boundary_ordinal", data["start_boundary_ordinal"]
            ),
            end_boundary_ordinal=_nonnegative_int(
                "end_boundary_ordinal", data["end_boundary_ordinal"]
            ),
            accounting=_mapping(data.get("accounting", {}), "accounting"),
        )


@dataclass(frozen=True)
class SessionStep:
    schema: str
    logical_boundaries: int
    boundary_ordinal: int
    tick: int
    tick_seconds: float
    terminal: bool

    @classmethod
    def from_dict(cls, data: Mapping[str, object]) -> SessionStep:
        return cls(
            schema=str(data["schema"]),
            logical_boundaries=_nonnegative_int("logical_boundaries", data["logical_boundaries"]),
            boundary_ordinal=_nonnegative_int("boundary_ordinal", data["boundary_ordinal"]),
            tick=_nonnegative_int("tick", data["tick"]),
            tick_seconds=_finite_float("tick_seconds", data["tick_seconds"]),
            terminal=bool(data["terminal"]),
        )


@dataclass(frozen=True)
class SessionStop:
    schema: str
    target: ObservationTarget
    boundary_ordinal: int
    tick: int
    tick_seconds: float
    terminal: bool

    @classmethod
    def from_dict(cls, data: Mapping[str, object]) -> SessionStop:
        target = data["target"]
        if not isinstance(target, Mapping):
            raise TypeError("session stop target must be a mapping")
        return cls(
            schema=str(data["schema"]),
            target=ObservationTarget.from_dict(target),
            boundary_ordinal=_nonnegative_int("boundary_ordinal", data["boundary_ordinal"]),
            tick=_nonnegative_int("tick", data["tick"]),
            tick_seconds=_finite_float("tick_seconds", data["tick_seconds"]),
            terminal=bool(data["terminal"]),
        )


@dataclass(frozen=True)
class BoundaryDescriptor:
    tick: int
    continuation: bool
    resource_internal: bool
    events: tuple[ObservationEventKey, ...]

    @classmethod
    def from_dict(cls, data: Mapping[str, object]) -> BoundaryDescriptor:
        events = data.get("events", ())
        if not isinstance(events, (list, tuple)):
            raise TypeError("boundary events must be an array")
        return cls(
            tick=_nonnegative_int("tick", data["tick"]),
            continuation=bool(data["continuation"]),
            resource_internal=bool(data["resource_internal"]),
            events=tuple(
                ObservationEventKey.from_dict(event)
                for event in events
                if isinstance(event, Mapping)
            ),
        )


@dataclass(frozen=True)
class ObservationEvent:
    key: ObservationEventKey
    payload_kind: str
    payload: object

    @classmethod
    def from_dict(cls, data: Mapping[str, object]) -> ObservationEvent:
        key = data["key"]
        if not isinstance(key, Mapping):
            raise TypeError("observation event key must be a mapping")
        return cls(
            key=ObservationEventKey.from_dict(key),
            payload_kind=str(data["payload_kind"]),
            payload=_freeze(data.get("payload")),
        )


@dataclass(frozen=True)
class ObservationSnapshot:
    schema: str
    execution: str
    boundary_ordinal: int
    tick: int
    tick_seconds: float
    canonical_state_fnv1a64: str
    canonical_signature_bytes: int
    next_boundary: BoundaryDescriptor | None
    terminal: bool
    jobs_submitted: int
    jobs_completed: int
    events: tuple[ObservationEvent, ...]
    cursors: tuple[Mapping[str, object], ...]
    instances: tuple[Mapping[str, object], ...]
    ready: tuple[Mapping[str, object], ...]
    running: tuple[Mapping[str, object], ...]
    ownerships: tuple[Mapping[str, object], ...]
    allocations: tuple[Mapping[str, object], ...]
    resources: tuple[Mapping[str, object], ...]
    qec: tuple[Mapping[str, object], ...]
    qec_buffer_tokens: tuple[Mapping[str, object], ...]
    accounting: Mapping[str, object]
    trace: Mapping[str, object]
    diagnostics: Mapping[str, object]

    @classmethod
    def from_dict(cls, data: Mapping[str, object]) -> ObservationSnapshot:
        next_boundary = data.get("next_boundary")
        if next_boundary is not None and not isinstance(next_boundary, Mapping):
            raise TypeError("next_boundary must be a mapping or None")
        events = data.get("events", ())
        if not isinstance(events, (list, tuple)):
            raise TypeError("events must be an array")
        return cls(
            schema=str(data["schema"]),
            execution=str(data["execution"]),
            boundary_ordinal=_nonnegative_int("boundary_ordinal", data["boundary_ordinal"]),
            tick=_nonnegative_int("tick", data["tick"]),
            tick_seconds=_finite_float("tick_seconds", data["tick_seconds"]),
            canonical_state_fnv1a64=str(data["canonical_state_fnv1a64"]),
            canonical_signature_bytes=_nonnegative_int(
                "canonical_signature_bytes", data["canonical_signature_bytes"]
            ),
            next_boundary=(
                BoundaryDescriptor.from_dict(next_boundary)
                if isinstance(next_boundary, Mapping)
                else None
            ),
            terminal=bool(data["terminal"]),
            jobs_submitted=_nonnegative_int("jobs_submitted", data["jobs_submitted"]),
            jobs_completed=_nonnegative_int("jobs_completed", data["jobs_completed"]),
            events=tuple(
                ObservationEvent.from_dict(event) for event in events if isinstance(event, Mapping)
            ),
            cursors=_rows(data.get("cursors", ()), "cursors"),
            instances=_rows(data.get("instances", ()), "instances"),
            ready=_rows(data.get("ready", ()), "ready"),
            running=_rows(data.get("running", ()), "running"),
            ownerships=_rows(data.get("ownerships", ()), "ownerships"),
            allocations=_rows(data.get("allocations", ()), "allocations"),
            resources=_rows(data.get("resources", ()), "resources"),
            qec=_rows(data.get("qec", ()), "qec"),
            qec_buffer_tokens=_rows(data.get("qec_buffer_tokens", ()), "qec_buffer_tokens"),
            accounting=_mapping(data.get("accounting", {}), "accounting"),
            trace=_mapping(data.get("trace", {}), "trace"),
            diagnostics=_mapping(data.get("diagnostics", {}), "diagnostics"),
        )

    def to_dict(self) -> dict[str, object]:
        return {
            "schema": self.schema,
            "execution": self.execution,
            "boundary_ordinal": self.boundary_ordinal,
            "tick": str(self.tick),
            "tick_seconds": self.tick_seconds,
            "canonical_state_fnv1a64": self.canonical_state_fnv1a64,
            "canonical_signature_bytes": self.canonical_signature_bytes,
            "next_boundary": (
                {
                    "tick": str(self.next_boundary.tick),
                    "continuation": self.next_boundary.continuation,
                    "resource_internal": self.next_boundary.resource_internal,
                    "events": [event.to_dict() for event in self.next_boundary.events],
                }
                if self.next_boundary is not None
                else None
            ),
            "terminal": self.terminal,
            "jobs_submitted": self.jobs_submitted,
            "jobs_completed": self.jobs_completed,
            "events": [
                {
                    "key": event.key.to_dict(),
                    "payload_kind": event.payload_kind,
                    "payload": _thaw(event.payload),
                }
                for event in self.events
            ],
            "cursors": _thaw(self.cursors),
            "instances": _thaw(self.instances),
            "ready": _thaw(self.ready),
            "running": _thaw(self.running),
            "ownerships": _thaw(self.ownerships),
            "allocations": _thaw(self.allocations),
            "resources": _thaw(self.resources),
            "qec": _thaw(self.qec),
            "qec_buffer_tokens": _thaw(self.qec_buffer_tokens),
            "accounting": _thaw(self.accounting),
            "trace": _thaw(self.trace),
            "diagnostics": _thaw(self.diagnostics),
        }


__all__ = [
    "BoundaryDescriptor",
    "ObservationEvent",
    "ObservationEventKey",
    "ObservationMetrics",
    "ObservationPhase",
    "ObservationPosition",
    "ObservationRange",
    "ObservationSnapshot",
    "ObservationTarget",
    "SessionStep",
    "SessionStop",
]
