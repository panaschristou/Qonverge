"""Native-engine scaffolding for HCU.

This package provides:

- a frozen normalized interface between Python and the native engine
- conversion helpers from existing HCU Python objects into that interface
- a bridge that calls the compiled native module when available
- a Python fallback simulator for early parity and schema validation
"""

from .bindings import (
    NativePreparedInputs,
    native_available,
    normalize_jobs_native,
    prepare_inputs,
    prepare_inputs_from_jobs,
    simulate_once,
)
from .config import (
    normalize_arrival_config,
    build_native_config,
    normalize_compilation_config,
    normalize_cutting_config,
    normalize_policy,
    normalize_planning_config,
    normalize_qec_config,
    normalize_qem_config,
    normalize_quality_config,
    normalize_sim_config,
)
from .graph import normalize_graph
from .job_lowering import normalize_jobs
from .interface import (
    NativeArrivalConfig,
    NativeCircuitCuttingConfig,
    NativeCompilationConfig,
    NativeConfig,
    NativeEdgeSpec,
    NativeGraphSpec,
    NativeJobSpec,
    NativeNodeSpec,
    NativePolicyConfig,
    NativePlanningConfig,
    NativeQECConfig,
    NativeQEMConfig,
    NativeQualityConfig,
    NativeRuntimeConfig,
    NativeSimConfig,
    NativeStageTask,
    NativeSummary,
)

__all__ = [
    "NativeArrivalConfig",
    "NativeCircuitCuttingConfig",
    "NativeCompilationConfig",
    "NativeConfig",
    "NativeEdgeSpec",
    "NativeGraphSpec",
    "NativeJobSpec",
    "NativeNodeSpec",
    "NativePolicyConfig",
    "NativePreparedInputs",
    "NativePlanningConfig",
    "NativeQECConfig",
    "NativeQEMConfig",
    "NativeQualityConfig",
    "NativeRuntimeConfig",
    "NativeSimConfig",
    "NativeStageTask",
    "NativeSummary",
    "build_native_config",
    "native_available",
    "normalize_jobs_native",
    "prepare_inputs",
    "prepare_inputs_from_jobs",
    "normalize_arrival_config",
    "normalize_compilation_config",
    "normalize_cutting_config",
    "normalize_graph",
    "normalize_jobs",
    "normalize_policy",
    "normalize_planning_config",
    "normalize_qec_config",
    "normalize_qem_config",
    "normalize_quality_config",
    "normalize_sim_config",
    "simulate_once",
]
