"""Adapt extension transports into typed Python result schemas."""

from __future__ import annotations

import json
from collections.abc import Mapping

from ..schema import NativeSummary


def summary_from_object(value: object) -> NativeSummary:
    if not isinstance(value, Mapping):
        raise TypeError("native summary object must be a mapping")
    return NativeSummary.from_dict(dict(value))


def summary_from_json(value: str) -> NativeSummary:
    decoded = json.loads(value)
    if not isinstance(decoded, Mapping):
        raise TypeError("native summary JSON must contain an object")
    return NativeSummary.from_dict(dict(decoded))


__all__ = ["summary_from_json", "summary_from_object"]
