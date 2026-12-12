"""Discovery and required access to the HybridQC PyO3 extension."""

from __future__ import annotations

import importlib
import importlib.machinery
import importlib.util
import os
import sys
import tempfile
from pathlib import Path
from typing import Any, Protocol, cast


class NativeModule(Protocol):

    def simulate_once_json(self, config_json: str, jobs_json: str) -> str: ...

    def simulate_once_obj(self, config: dict[str, Any], jobs: list[dict[str, Any]]) -> object: ...

    def prepare_simulation_obj(
        self, config: dict[str, Any], jobs: list[dict[str, Any]]
    ) -> object: ...

    def normalize_jobs_raw_obj(
        self, config: dict[str, Any], jobs: list[dict[str, Any]]
    ) -> object: ...

    def prepare_simulation_raw_obj(
        self, config: dict[str, Any], jobs: list[dict[str, Any]]
    ) -> object: ...


def load_local_native_module() -> NativeModule | None:
    """Load a locally built extension when it is not installed.

    macOS ``cargo build`` artifacts use a ``.dylib`` suffix, while Python
    expects an extension suffix. A temporary symlink supplies the importable
    filename without copying or modifying the build artifact.
    """

    root = Path(__file__).resolve().parents[4]
    artifacts = {
        profile: root
        / "extensions"
        / "hcu_native_rust"
        / "target"
        / profile
        / "libhcu_native_rs.dylib"
        for profile in ("debug", "release")
    }
    profile = os.environ.get("HYBRIDQC_NATIVE_BUILD_PROFILE", "auto").strip().lower()
    candidates: tuple[Path, ...]
    if profile == "auto":
        candidates = (artifacts["debug"], artifacts["release"])
    elif profile in artifacts:
        candidates = (artifacts[profile],)
    else:
        raise ValueError("HYBRIDQC_NATIVE_BUILD_PROFILE must be 'auto', 'debug', or 'release'")

    ext_suffix = next(
        (suffix for suffix in importlib.machinery.EXTENSION_SUFFIXES if suffix.endswith(".so")),
        None,
    )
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
        return cast(NativeModule, module)
    return None


def _discover_native_module() -> NativeModule | None:
    module = load_local_native_module()
    if module is not None:
        return module
    try:
        installed = importlib.import_module("hcu_native_rs")
    except ImportError:
        return None
    return cast(NativeModule, installed)


_NATIVE_MODULE = _discover_native_module()


def native_module() -> NativeModule | None:
    return _NATIVE_MODULE


def require_native_module() -> NativeModule:
    """Return the production scheduler extension or fail with build guidance."""

    module = _NATIVE_MODULE
    if module is None:
        raise RuntimeError(
            "HybridQC 0.2 requires the compiled 'hcu_native_rs' extension. "
            "Build it with maturin from "
            "extensions/hcu_native_rust/crates/hcu_native_py/Cargo.toml."
        )
    return module


def native_available() -> bool:
    return _NATIVE_MODULE is not None


__all__ = [
    "NativeModule",
    "load_local_native_module",
    "native_available",
    "native_module",
    "require_native_module",
]
