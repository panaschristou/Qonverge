"""Compatibility facade for deterministic native replica selection."""

from .lowering.replicas import ReplicaChooser, pick_node

__all__ = ["ReplicaChooser", "pick_node"]
