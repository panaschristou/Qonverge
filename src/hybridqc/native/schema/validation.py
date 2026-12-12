"""Strict wire-schema validation helpers."""

from __future__ import annotations

import math
import struct
from typing import Any, cast


def _strict_real(name: str, value: object) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise TypeError(f"{name} must be a real number")
    result = float(value)
    if not math.isfinite(result):
        raise ValueError(f"{name} must be finite")
    return result


def _strict_int(name: str, value: object, bits: int, *, nonnegative: bool = False) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError(f"{name} must be an integer")
    lower = 0 if nonnegative else -(1 << (bits - 1))
    upper = (1 << (bits - 1)) - 1
    if not lower <= value <= upper:
        raise ValueError(f"{name} must fit in i{bits}")
    return value


def _strict_i64(name: str, value: object, *, nonnegative: bool = False) -> int:
    return _strict_int(name, value, 64, nonnegative=nonnegative)


def _strict_i32(name: str, value: object, *, nonnegative: bool = False) -> int:
    return _strict_int(name, value, 32, nonnegative=nonnegative)


def _strict_uint(name: str, value: object, bits: int) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError(f"{name} must be an integer")
    if not 0 <= value <= (1 << bits) - 1:
        raise ValueError(f"{name} must fit in u{bits}")
    return value


def _ceil_i64(name: str, value: float) -> int:
    if not math.isfinite(value) or not -(1 << 63) <= value < (1 << 63):
        raise ValueError(f"{name} must fit in i64")
    return math.ceil(value)


def _require_exact_fields(data: object, expected: set[str], label: str) -> dict[str, Any]:
    if not isinstance(data, dict) or set(data) != expected:
        raise TypeError(f"{label} has missing or unexpected fields")
    return cast(dict[str, Any], data)


def _f64_bits(value: float) -> str:
    value = float(value)
    if value == 0.0:
        value = 0.0
    return struct.pack(">d", value).hex()


def _strict_f64_bits(
    name: str,
    bits: object,
    *,
    positive: bool = False,
    canonical_zero: bool = False,
) -> float:
    if not isinstance(bits, str) or len(bits) != 16 or bits != bits.lower():
        raise ValueError(f"{name} must be 16 lowercase hex digits")
    try:
        value = float(struct.unpack(">d", bytes.fromhex(bits))[0])
    except (ValueError, struct.error) as exc:
        raise ValueError(f"{name} must be 16 lowercase hex digits") from exc
    if canonical_zero and value == 0.0 and math.copysign(1.0, value) < 0.0:
        raise ValueError(f"{name} must encode canonical positive zero")
    if not math.isfinite(value) or value < 0.0 or (positive and value == 0.0):
        qualifier = "positive" if positive else "nonnegative"
        raise ValueError(f"{name} must encode a finite {qualifier} value")
    return value
