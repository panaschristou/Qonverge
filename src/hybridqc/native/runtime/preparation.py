"""Conversion of typed and raw Python inputs into extension transports."""

from __future__ import annotations

import json
from collections.abc import Iterable, Mapping
from dataclasses import asdict, dataclass, is_dataclass
from typing import Any, cast

from ..schema import NativeConfig, NativeJobSpec
from .loader import native_module


@dataclass(frozen=True)
class NativePreparedInputs:
    config_dict: dict[str, Any]
    jobs_dict: list[dict[str, Any]]
    config_json: str
    jobs_json: str
    rust_handle: object | None = None


def raw_job_to_dict(job: object) -> dict[str, Any]:
    if isinstance(job, Mapping):
        data = dict(job)
    else:
        data = dict(cast(Mapping[str, Any], getattr(job, "__dict__", {})))
        if not data:
            raise TypeError("raw job must be a dict-like object or expose __dict__")
    pubs = data.get("dqc_pubs")
    if pubs:
        pub_dicts = []
        for pub in pubs:
            if isinstance(pub, dict):
                pub_dicts.append(dict(pub))
            elif is_dataclass(pub):
                pub_dicts.append(asdict(cast(Any, pub)))
            else:
                pub_dict = dict(cast(Mapping[str, Any], getattr(pub, "__dict__", {})))
                if not pub_dict:
                    raise TypeError("dqc_pubs entries must be dict-like or dataclass objects")
                pub_dicts.append(pub_dict)
        data["dqc_pubs"] = pub_dicts
        data["dqc_pub_count"] = len(pub_dicts)
        data["dqc_num_circuits"] = len(pub_dicts)
        if pub_dicts:
            first_shots = int(pub_dicts[0].get("shots", data.get("dqc_shots", 1_000)))
            data["dqc_shots_per_pub"] = first_shots
            data["dqc_shots"] = first_shots

    pub_count = data.get("dqc_pub_count")
    if pub_count is None:
        data["dqc_pub_count"] = int(data.get("dqc_num_circuits", 64))
    else:
        data["dqc_num_circuits"] = int(pub_count)
    shots_per_pub = data.get("dqc_shots_per_pub")
    if shots_per_pub is None:
        data["dqc_shots_per_pub"] = int(data.get("dqc_shots", 1_000))
    else:
        data["dqc_shots"] = int(shots_per_pub)
    return data


def _mapping_to_dict(value: object, label: str) -> dict[str, Any]:
    if not isinstance(value, Mapping):
        raise TypeError(f"{label} must be a mapping")
    return dict(value)


def attach_python_lowering_rng(
    config: NativeConfig, raw_jobs: list[dict[str, Any]]
) -> list[dict[str, Any]]:
    _ = config
    return raw_jobs


def prepare_inputs(config: NativeConfig, jobs: Iterable[NativeJobSpec]) -> NativePreparedInputs:
    job_list: list[NativeJobSpec] = list(jobs)
    config_dict = config.to_dict()
    jobs_dict = [job.to_dict() for job in job_list]
    module = native_module()
    rust_handle = None
    if module is not None and hasattr(module, "prepare_simulation_obj"):
        rust_handle = module.prepare_simulation_obj(config_dict, jobs_dict)
    return NativePreparedInputs(
        config_dict=config_dict,
        jobs_dict=jobs_dict,
        config_json=json.dumps(config_dict),
        jobs_json=json.dumps(jobs_dict),
        rust_handle=rust_handle,
    )


def normalize_jobs_native(config: NativeConfig, jobs: Iterable[object]) -> list[NativeJobSpec]:
    raw_jobs = attach_python_lowering_rng(config, [raw_job_to_dict(job) for job in jobs])
    module = native_module()
    if module is not None and hasattr(module, "normalize_jobs_raw_obj"):
        raw = module.normalize_jobs_raw_obj(config.to_dict(), raw_jobs)
        if not isinstance(raw, Iterable):
            raise TypeError("native raw-job normalization must return an iterable")
        return [NativeJobSpec.from_dict(_mapping_to_dict(item, "normalized job")) for item in raw]
    raise RuntimeError("Native module with raw-job normalization is not available")


def prepare_inputs_from_jobs(config: NativeConfig, jobs: Iterable[object]) -> NativePreparedInputs:
    raw_jobs = attach_python_lowering_rng(config, [raw_job_to_dict(job) for job in jobs])
    module = native_module()
    if module is not None and hasattr(module, "prepare_simulation_raw_obj"):
        config_dict = config.to_dict()
        rust_handle = module.prepare_simulation_raw_obj(config_dict, raw_jobs)
        return NativePreparedInputs(
            config_dict=config_dict,
            jobs_dict=[],
            config_json=json.dumps(config_dict),
            jobs_json="[]",
            rust_handle=rust_handle,
        )
    raise RuntimeError("Native module with raw-job preparation is not available")


__all__ = [
    "NativePreparedInputs",
    "attach_python_lowering_rng",
    "normalize_jobs_native",
    "prepare_inputs",
    "prepare_inputs_from_jobs",
    "raw_job_to_dict",
]
