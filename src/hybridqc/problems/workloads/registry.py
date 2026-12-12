"""Registry mapping workload names to samplers and BQM builders."""

from __future__ import annotations

from typing import Callable, Dict, Tuple

import dimod

from .unit_commitment import UnitCommitmentSpec, random_unit_commitment, build_unit_commitment_bqm
from .transmission_switching import (
    TransmissionSwitchingSpec,
    random_transmission_switching,
    build_transmission_switching_bqm,
)
from .job_shop import JobShopSpec, random_job_shop_instance, build_job_shop_bqm
from .vehicle_routing import VehicleRoutingSpec, random_vrp_instance, build_vrp_bqm
from .cloud_scheduling import CloudSchedulingSpec, random_cloud_instance, build_cloud_scheduling_bqm
from .bin_packing import BinPackingSpec, random_bin_packing_instance, build_bin_packing_bqm
from .feature_selection import FeatureSelectionSpec, random_feature_selection_instance, build_feature_selection_bqm

WorkloadSpec = Tuple[Callable[..., object], Callable[[object], dimod.BinaryQuadraticModel]]


WORKLOADS: Dict[str, WorkloadSpec] = {
    "unit_commitment": (random_unit_commitment, build_unit_commitment_bqm),
    "transmission_switching": (random_transmission_switching, build_transmission_switching_bqm),
    "job_shop": (random_job_shop_instance, build_job_shop_bqm),
    "vehicle_routing": (random_vrp_instance, build_vrp_bqm),
    "cloud_scheduling": (random_cloud_instance, build_cloud_scheduling_bqm),
    "bin_packing": (random_bin_packing_instance, build_bin_packing_bqm),
    "feature_selection": (random_feature_selection_instance, build_feature_selection_bqm),
}


def list_workloads() -> Tuple[str, ...]:
    return tuple(sorted(WORKLOADS.keys()))


def build_bqm_for_workload(name: str, *, seed: int | None = None) -> dimod.BinaryQuadraticModel:
    try:
        sampler, builder = WORKLOADS[name]
    except KeyError as exc:
        raise ValueError(f"Unknown workload '{name}'. Options: {', '.join(list_workloads())}") from exc
    spec = sampler(seed=seed)  # type: ignore[arg-type]
    return builder(spec)  # type: ignore[arg-type]


__all__ = ["WORKLOADS", "list_workloads", "build_bqm_for_workload"]
