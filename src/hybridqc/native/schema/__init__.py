"""Canonical Python schemas for the native HybridQC boundary.

The classes in this package own validation and serialization.  The historical
``hybridqc.native.interface`` module re-exports them for compatibility.
"""

from .configuration import (
    NativeArrivalConfig,
    NativeArrivalReplayEntry,
    NativeCircuitCuttingConfig,
    NativeCompilationConfig,
    NativePolicyConfig,
    NativeQECConfig,
    NativeQEMConfig,
    NativeQualityConfig,
    NativeRuntimeConfig,
    NativeSchedulerConfig,
    NativeSimConfig,
)
from .jobs import NativeJobSpec
from .observation import (
    BoundaryDescriptor,
    ObservationEvent,
    ObservationEventKey,
    ObservationMetrics,
    ObservationPhase,
    ObservationPosition,
    ObservationRange,
    ObservationSnapshot,
    ObservationTarget,
    SessionStep,
    SessionStop,
)
from .planning import NativePlanningConfig, NativePlanningJobFact, NativePlanningManifest
from .quality import (
    NativeQualityLoadSheddingContract,
    NativeQualityLoadSheddingDerivedFacts,
    NativeQualityLoadSheddingRawFacts,
)
from .request import NativeConfig
from .results import NativeSchedulerDiagnostics, NativeSummary
from .tasks import NativeStageTask
from .topology import NativeEdgeSpec, NativeGraphSpec, NativeNodeSpec

__all__ = [
    "BoundaryDescriptor",
    "NativeArrivalConfig",
    "NativeArrivalReplayEntry",
    "NativeCircuitCuttingConfig",
    "NativeCompilationConfig",
    "NativeConfig",
    "NativeEdgeSpec",
    "NativeGraphSpec",
    "NativeJobSpec",
    "NativeNodeSpec",
    "NativePlanningConfig",
    "NativePlanningJobFact",
    "NativePlanningManifest",
    "NativePolicyConfig",
    "NativeQECConfig",
    "NativeQEMConfig",
    "NativeQualityConfig",
    "NativeQualityLoadSheddingContract",
    "NativeQualityLoadSheddingDerivedFacts",
    "NativeQualityLoadSheddingRawFacts",
    "NativeRuntimeConfig",
    "NativeSchedulerConfig",
    "NativeSchedulerDiagnostics",
    "NativeSimConfig",
    "NativeStageTask",
    "NativeSummary",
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
