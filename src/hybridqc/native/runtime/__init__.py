"""Canonical native-extension execution boundary."""

from .execution import simulate_once, simulate_once_json
from .loader import native_available, native_module, require_native_module
from .preparation import (
    NativePreparedInputs,
    normalize_jobs_native,
    prepare_inputs,
    prepare_inputs_from_jobs,
)
from .session import NativeObservationArchive, NativeSimulationSession, prepare_session

__all__ = [
    "NativeObservationArchive",
    "NativePreparedInputs",
    "NativeSimulationSession",
    "native_available",
    "native_module",
    "normalize_jobs_native",
    "prepare_inputs",
    "prepare_inputs_from_jobs",
    "prepare_session",
    "require_native_module",
    "simulate_once",
    "simulate_once_json",
]
