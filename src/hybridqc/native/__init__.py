"""Canonical Python boundary for the HybridQC native v2 engine.

This package provides:

- validated, normalized wire schemas shared with the Rust extension;
- lowering from rich HybridQC Python objects into those schemas;
- explicit loading and execution through the required compiled native scheduler;
- stable typed-object and JSON entry points for orchestration.

The Rust v2 transition-system scheduler is the production semantic authority.
Python modules own transport, lowering, orchestration, and compatibility, not a
second implementation of canonical scheduler behavior.
"""

from .bindings import (
    NativePreparedInputs,
    native_available,
    normalize_jobs_native,
    prepare_inputs,
    prepare_inputs_from_jobs,
    simulate_once,
    simulate_once_json,
)
from .config import (
    build_legacy_arrival_replay_config,
    build_native_config,
    normalize_arrival_config,
    normalize_compilation_config,
    normalize_cutting_config,
    normalize_planning_config,
    normalize_policy,
    normalize_qec_config,
    normalize_qem_config,
    normalize_quality_config,
    normalize_sim_config,
)
from .graph import normalize_graph
from .job_lowering import normalize_jobs
from .runtime.session import NativeObservationArchive, NativeSimulationSession, prepare_session
from .schema import (
    BoundaryDescriptor,
    NativeArrivalConfig,
    NativeArrivalReplayEntry,
    NativeCircuitCuttingConfig,
    NativeCompilationConfig,
    NativeConfig,
    NativeEdgeSpec,
    NativeGraphSpec,
    NativeJobSpec,
    NativeNodeSpec,
    NativePlanningConfig,
    NativePolicyConfig,
    NativeQECConfig,
    NativeQEMConfig,
    NativeQualityConfig,
    NativeRuntimeConfig,
    NativeSchedulerConfig,
    NativeSimConfig,
    NativeStageTask,
    NativeSummary,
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
    "NativeObservationArchive",
    "NativePlanningConfig",
    "NativePolicyConfig",
    "NativePreparedInputs",
    "NativeQECConfig",
    "NativeQEMConfig",
    "NativeQualityConfig",
    "NativeRuntimeConfig",
    "NativeSchedulerConfig",
    "NativeSimConfig",
    "NativeSimulationSession",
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
    "build_legacy_arrival_replay_config",
    "build_native_config",
    "native_available",
    "normalize_arrival_config",
    "normalize_compilation_config",
    "normalize_cutting_config",
    "normalize_graph",
    "normalize_jobs",
    "normalize_jobs_native",
    "normalize_planning_config",
    "normalize_policy",
    "normalize_qec_config",
    "normalize_qem_config",
    "normalize_quality_config",
    "normalize_sim_config",
    "prepare_inputs",
    "prepare_inputs_from_jobs",
    "prepare_session",
    "simulate_once",
    "simulate_once_json",
]
