"""FIFO HCU scheduling policy."""

from __future__ import annotations

from .base import PolicyBase


class FIFOPolicy(PolicyBase):
    name = "fifo"


__all__ = ["FIFOPolicy"]
