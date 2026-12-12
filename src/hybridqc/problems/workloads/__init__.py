"""Hybrid-friendly workload generators and QUBO/BQM builders."""

from .unit_commitment import UnitCommitmentSpec, random_unit_commitment, build_unit_commitment_bqm
from .transmission_switching import TransmissionSwitchingSpec, random_transmission_switching, build_transmission_switching_bqm
from .job_shop import JobShopSpec, random_job_shop_instance, build_job_shop_bqm
from .vehicle_routing import VehicleRoutingSpec, random_vrp_instance, build_vrp_bqm
from .cloud_scheduling import CloudSchedulingSpec, random_cloud_instance, build_cloud_scheduling_bqm
from .bin_packing import BinPackingSpec, random_bin_packing_instance, build_bin_packing_bqm
from .feature_selection import FeatureSelectionSpec, random_feature_selection_instance, build_feature_selection_bqm

__all__ = [
    "UnitCommitmentSpec",
    "random_unit_commitment",
    "build_unit_commitment_bqm",
    "TransmissionSwitchingSpec",
    "random_transmission_switching",
    "build_transmission_switching_bqm",
    "JobShopSpec",
    "random_job_shop_instance",
    "build_job_shop_bqm",
    "VehicleRoutingSpec",
    "random_vrp_instance",
    "build_vrp_bqm",
    "CloudSchedulingSpec",
    "random_cloud_instance",
    "build_cloud_scheduling_bqm",
    "BinPackingSpec",
    "random_bin_packing_instance",
    "build_bin_packing_bqm",
    "FeatureSelectionSpec",
    "random_feature_selection_instance",
    "build_feature_selection_bqm",
]
