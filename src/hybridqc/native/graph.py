"""Compatibility facade for native graph normalization."""

from hybridqc.hcu.topology import HCUCompleteGraph

from .lowering.graph import normalize_graph as _normalize_graph
from .schema import NativeGraphSpec


def normalize_graph(graph: HCUCompleteGraph) -> NativeGraphSpec:
    return _normalize_graph(graph)


__all__ = ["normalize_graph"]
