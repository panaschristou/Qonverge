"""Compatibility facade for native extension execution.

Discovery, transport preparation, result adaptation, and backend selection are
owned by :mod:`hybridqc.native.runtime`.
"""

from .runtime import (
    NativePreparedInputs,
    native_available,
    normalize_jobs_native,
    prepare_inputs,
    prepare_inputs_from_jobs,
    prepare_session,
    simulate_once,
    simulate_once_json,
)
from .runtime.loader import native_module
from .runtime.session import NativeSimulationSession

# Kept for callers that inspect the loaded extension through the historical
# module. Runtime code obtains the same object from the canonical loader.
_native_mod = native_module()

__all__ = [
    "NativePreparedInputs",
    "NativeSimulationSession",
    "native_available",
    "normalize_jobs_native",
    "prepare_inputs",
    "prepare_inputs_from_jobs",
    "prepare_session",
    "simulate_once",
    "simulate_once_json",
]
