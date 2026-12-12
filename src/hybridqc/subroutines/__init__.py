"""Subroutine models used by HybridQC simulations and native lowering.

Exports are loaded lazily so importing one subroutine does not initialize the
simulator and every other subroutine package as a side effect.
"""

from __future__ import annotations

from importlib import import_module
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from .circuit_cutting import CircuitCuttingConfig
    from .compilation import CompilationConfig
    from .qec import QECConfig
    from .qem import QEMConfig
    from .quality import QualityModelBase, TimeToTargetQualityModel


_EXPORTS = {
    "CircuitCuttingConfig": (".circuit_cutting", "CircuitCuttingConfig"),
    "CompilationConfig": (".compilation", "CompilationConfig"),
    "QECConfig": (".qec", "QECConfig"),
    "QEMConfig": (".qem", "QEMConfig"),
    "QualityModelBase": (".quality", "QualityModelBase"),
    "TimeToTargetQualityModel": (".quality", "TimeToTargetQualityModel"),
}


def __getattr__(name: str):
    target = _EXPORTS.get(name)
    if target is None:
        raise AttributeError(name)
    module_name, attribute = target
    value = getattr(import_module(module_name, __name__), attribute)
    globals()[name] = value
    return value


def __dir__() -> list[str]:
    return sorted(set(globals()) | set(_EXPORTS))


__all__ = list(_EXPORTS)
