"""Feature selection QUBO/BQM builder."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Dict, Tuple

import dimod
import numpy as np


@dataclass
class FeatureSelectionSpec:
    features: int = 12
    correlations: np.ndarray | None = None  # shape (features, features)
    relevance: np.ndarray | None = None  # shape (features,)
    sparsity_penalty: float = 0.5
    redundancy_penalty: float = 1.0


def random_feature_selection_instance(features: int = 12, seed: int | None = None) -> FeatureSelectionSpec:
    rng = np.random.default_rng(seed)
    corr = rng.uniform(-1.0, 1.0, size=(features, features))
    corr = (corr + corr.T) / 2.0
    np.fill_diagonal(corr, 1.0)
    relevance = rng.uniform(0.0, 1.0, size=features)
    return FeatureSelectionSpec(features=features, correlations=corr, relevance=relevance)


def build_feature_selection_bqm(spec: FeatureSelectionSpec) -> dimod.BinaryQuadraticModel:
    n = spec.features
    corr = spec.correlations if spec.correlations is not None else np.eye(n)
    rel = spec.relevance if spec.relevance is not None else np.ones(n)

    lin: Dict[int, float] = {}
    quad: Dict[Tuple[int, int], float] = {}
    offset = 0.0

    for i in range(n):
        lin[i] = lin.get(i, 0.0) - float(rel[i])  # reward relevance
        lin[i] += spec.sparsity_penalty  # encourage sparsity

    for i in range(n):
        for j in range(i + 1, n):
            quad[(i, j)] = quad.get((i, j), 0.0) + spec.redundancy_penalty * abs(float(corr[i, j]))

    bqm = dimod.BinaryQuadraticModel({}, {}, offset, dimod.BINARY)
    for v, coeff in lin.items():
        bqm.add_variable(v, coeff)
    for (u, v), coeff in quad.items():
        bqm.add_interaction(u, v, coeff)
    return bqm


__all__ = ["FeatureSelectionSpec", "random_feature_selection_instance", "build_feature_selection_bqm"]
