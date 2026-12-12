"""Required-native execution routes for the canonical v2 scheduler."""

from __future__ import annotations

from collections.abc import Iterable
from typing import Protocol, cast

from ..schema import NativeConfig, NativeJobSpec, NativeSummary
from .loader import require_native_module
from .preparation import NativePreparedInputs, prepare_inputs
from .results import summary_from_json, summary_from_object


class _NativeSimulationHandle(Protocol):
    def simulate(self) -> object: ...


def simulate_once(
    config: NativeConfig,
    jobs: Iterable[NativeJobSpec],
    *,
    prepared_inputs: NativePreparedInputs | None = None,
    prefer_json_fast_path: bool = False,
) -> NativeSummary:
    module = require_native_module()
    job_list: list[NativeJobSpec] = list(jobs)
    prepared = prepared_inputs or prepare_inputs(config, job_list)
    if prefer_json_fast_path:
        return summary_from_json(
            module.simulate_once_json(prepared.config_json, prepared.jobs_json)
        )
    if prepared.rust_handle is not None and hasattr(prepared.rust_handle, "simulate"):
        handle = cast(_NativeSimulationHandle, prepared.rust_handle)
        return summary_from_object(handle.simulate())
    return summary_from_object(module.simulate_once_obj(prepared.config_dict, prepared.jobs_dict))


def simulate_once_json(config_json: str, jobs_json: str) -> NativeSummary:
    """Execute already-serialized native inputs through the canonical engine."""

    module = require_native_module()
    return summary_from_json(module.simulate_once_json(config_json, jobs_json))


__all__ = ["simulate_once", "simulate_once_json"]
