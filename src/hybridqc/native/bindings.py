"""Python binding wrapper for the native HCU engine scaffold."""

from __future__ import annotations

import importlib.util
import json
import os
import sys
import tempfile
from dataclasses import asdict, dataclass, is_dataclass
from pathlib import Path
from typing import Iterable, List, Optional

from hybridqc.simulator.workloads.spec import STAGES

from .fallback import simulate_once as _simulate_once_fallback
from .interface import NativeConfig, NativeJobSpec, NativeSummary


@dataclass(frozen=True)
class NativePreparedInputs:
    config_dict: dict
    jobs_dict: list[dict]
    config_json: str
    jobs_json: str
    rust_handle: object | None = None


def _raw_job_to_dict(job: object) -> dict:
    if isinstance(job, dict):
        data = dict(job)
    else:
        data = dict(getattr(job, "__dict__", {}))
        if not data:
            raise TypeError("raw job must be a dict-like object or expose __dict__")
    pubs = data.get("dqc_pubs")
    if pubs:
        pub_dicts = []
        for pub in pubs:
            if isinstance(pub, dict):
                pub_dicts.append(dict(pub))
            elif is_dataclass(pub):
                pub_dicts.append(asdict(pub))
            else:
                pub_dict = dict(getattr(pub, "__dict__", {}))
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


def _attach_python_lowering_rng(config: NativeConfig, raw_jobs: list[dict]) -> list[dict]:
    return raw_jobs


def _load_local_native_module() -> Optional[object]:
    """Load a locally built Rust extension when it is not installed in site-packages.

    On macOS, `cargo build --features python-module` produces `libhcu_native_rs.dylib`,
    which is not directly importable by Python because extension modules are expected to
    have a standard extension suffix such as `.so`. We symlink the built library into a
    temporary directory with the expected filename and import from there.
    """

    root = Path(__file__).resolve().parents[3]
    candidates = (
        root / "extensions" / "hcu_native_rust" / "target" / "debug" / "libhcu_native_rs.dylib",
        root / "extensions" / "hcu_native_rust" / "target" / "release" / "libhcu_native_rs.dylib",
    )

    ext_suffix = next((s for s in importlib.machinery.EXTENSION_SUFFIXES if s.endswith(".so")), None)
    if ext_suffix is None:
        return None

    link_dir = Path(tempfile.gettempdir()) / "hybridqc_native_import"
    link_dir.mkdir(parents=True, exist_ok=True)
    link_path = link_dir / f"hcu_native_rs_{os.getpid()}{ext_suffix}"
    for built in candidates:
        if not built.exists():
            continue
        try:
            if link_path.exists() or link_path.is_symlink():
                link_path.unlink()
            os.symlink(built, link_path)
        except FileExistsError:
            link_path.unlink()
            os.symlink(built, link_path)

        spec = importlib.util.spec_from_file_location("hcu_native_rs", str(link_path))
        if spec is None or spec.loader is None:
            continue
        try:
            module = importlib.util.module_from_spec(spec)
            sys.modules["hcu_native_rs"] = module
            spec.loader.exec_module(module)
        except ImportError:
            sys.modules.pop("hcu_native_rs", None)
            continue
        return module
    return None


_native_mod = _load_local_native_module()
if _native_mod is None:
    try:
        import hcu_native_rs as _native_mod  # type: ignore
    except ImportError:
        _native_mod = None


def native_available() -> bool:
    return _native_mod is not None


def prepare_inputs(config: NativeConfig, jobs: Iterable[NativeJobSpec]) -> NativePreparedInputs:
    job_list: List[NativeJobSpec] = list(jobs)
    config_dict = config.to_dict()
    jobs_dict = [j.to_dict() for j in job_list]
    rust_handle = None
    if _native_mod is not None and hasattr(_native_mod, "prepare_simulation_obj"):
        rust_handle = _native_mod.prepare_simulation_obj(config_dict, jobs_dict)
    return NativePreparedInputs(
        config_dict=config_dict,
        jobs_dict=jobs_dict,
        config_json=json.dumps(config_dict),
        jobs_json=json.dumps(jobs_dict),
        rust_handle=rust_handle,
    )


def normalize_jobs_native(config: NativeConfig, jobs: Iterable[object]) -> list[NativeJobSpec]:
    raw_jobs = _attach_python_lowering_rng(config, [_raw_job_to_dict(job) for job in jobs])
    if _native_mod is not None and hasattr(_native_mod, "normalize_jobs_raw_obj"):
        raw = _native_mod.normalize_jobs_raw_obj(config.to_dict(), raw_jobs)
        return [NativeJobSpec.from_dict(dict(item)) for item in list(raw)]
    raise RuntimeError("Native module with raw-job normalization is not available")


def prepare_inputs_from_jobs(config: NativeConfig, jobs: Iterable[object]) -> NativePreparedInputs:
    raw_jobs = _attach_python_lowering_rng(config, [_raw_job_to_dict(job) for job in jobs])
    if _native_mod is not None and hasattr(_native_mod, "prepare_simulation_raw_obj"):
        rust_handle = _native_mod.prepare_simulation_raw_obj(config.to_dict(), raw_jobs)
        return NativePreparedInputs(
            config_dict=config.to_dict(),
            jobs_dict=[],
            config_json=json.dumps(config.to_dict()),
            jobs_json="[]",
            rust_handle=rust_handle,
        )
    raise RuntimeError("Native module with raw-job preparation is not available")


def simulate_once(
    config: NativeConfig,
    jobs: Iterable[NativeJobSpec],
    *,
    allow_python_fallback: bool = True,
    prepared_inputs: NativePreparedInputs | None = None,
    prefer_json_fast_path: bool = False,
) -> NativeSummary:
    job_list: List[NativeJobSpec] = list(jobs)
    if _native_mod is not None:
        prepared = prepared_inputs or prepare_inputs(config, job_list)
        if prefer_json_fast_path and hasattr(_native_mod, "simulate_once_json"):
            raw = _native_mod.simulate_once_json(
                prepared.config_json,
                prepared.jobs_json,
            )
            return NativeSummary.from_dict(json.loads(raw))
        if prepared.rust_handle is not None and hasattr(prepared.rust_handle, "simulate"):
            raw_obj = prepared.rust_handle.simulate()
            return NativeSummary.from_dict(dict(raw_obj))
        if hasattr(_native_mod, "simulate_once_obj"):
            raw_obj = _native_mod.simulate_once_obj(prepared.config_dict, prepared.jobs_dict)
            return NativeSummary.from_dict(dict(raw_obj))
        raw = _native_mod.simulate_once_json(
            prepared.config_json,
            prepared.jobs_json,
        )
        return NativeSummary.from_dict(json.loads(raw))
    if allow_python_fallback:
        return _simulate_once_fallback(config, job_list)
    raise RuntimeError(
        "Native module 'hcu_native_rs' is not available. Build the Rust extension "
        "under extensions/hcu_native_rust or enable Python fallback."
    )


__all__ = [
    "NativePreparedInputs",
    "native_available",
    "normalize_jobs_native",
    "prepare_inputs",
    "prepare_inputs_from_jobs",
    "simulate_once",
]
