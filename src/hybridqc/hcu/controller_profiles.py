"""Controller provider profiles and runtime presets for HCU simulations."""

from __future__ import annotations

from dataclasses import dataclass, replace
from typing import Dict, Optional, Tuple

from .runtime_profiles import ControlRuntimeModel


@dataclass(frozen=True)
class ControllerProviderProfile:
    key: str
    label: str
    default_control_variant: str = "host_relay"
    dqc_ctrl_postprocess_s: Optional[float] = None
    dqc_ctrl_stage_extra_s: float = 0.0
    qec_ctrl_readout_s: Optional[float] = None
    qec_decode_s: Optional[float] = None
    qec_ctrl_apply_s: Optional[float] = None
    max_dynamic_circuits: Optional[int] = None
    max_ops_per_circuit: Optional[int] = None
    max_feedback_hz: Optional[float] = None
    supports_variants: Tuple[str, ...] = (
        "host_relay",
        "controller_processing",
        "ctrl_to_ctrl",
        "cryo_edge_controller",
        "hierarchical_controller_mesh",
        "qpu_direct",
        "full_bypass",
    )
    notes: str = ""
    sources: Tuple[str, ...] = ()


_PROFILES: Dict[str, ControllerProviderProfile] = {
    "generic": ControllerProviderProfile(
        key="generic",
        label="Generic Controller",
        default_control_variant="host_relay",
        notes="No provider-specific overrides.",
    ),
    "ibm_gen3_dynamic": ControllerProviderProfile(
        key="ibm_gen3_dynamic",
        label="IBM Dynamic-Circuit Controller (Gen3-like)",
        default_control_variant="controller_processing",
        dqc_ctrl_postprocess_s=0.6e-6,
        qec_ctrl_readout_s=2.0e-6,
        qec_decode_s=40.0e-6,
        qec_ctrl_apply_s=0.8e-6,
        max_dynamic_circuits=300_000,
        max_ops_per_circuit=20_000_000,
        max_feedback_hz=1.0 / 0.6e-6,
        notes="Sub-microsecond generated-control latency with dynamic-circuit memory constraints.",
        sources=(
            "https://www.ibm.com/quantum/blog/quantum-dynamic-circuits",
            "https://quantum.cloud.ibm.com/docs/guides/classical-feedforward-and-control-flow",
        ),
    ),
    "qm_opx_plus": ControllerProviderProfile(
        key="qm_opx_plus",
        label="Quantum Machines OPX+ / OPX1000",
        default_control_variant="controller_processing",
        dqc_ctrl_postprocess_s=224e-9,
        qec_ctrl_readout_s=1.0e-6,
        qec_decode_s=18.0e-6,
        qec_ctrl_apply_s=0.35e-6,
        max_feedback_hz=1.0 / 224e-9,
        notes="Real-time feedback latency in the 224-272 ns range for conditional operations.",
        sources=(
            "https://www.quantum-machines.co/solutions/quantum-computing/",
        ),
    ),
    "qblox_cluster": ControllerProviderProfile(
        key="qblox_cluster",
        label="Qblox Cluster",
        default_control_variant="controller_processing",
        dqc_ctrl_postprocess_s=388e-9,
        qec_ctrl_readout_s=1.2e-6,
        qec_decode_s=22.0e-6,
        qec_ctrl_apply_s=0.45e-6,
        max_feedback_hz=1.0 / 388e-9,
        notes="Fast conditional feedback around 388 ns with deterministic timing fabric.",
        sources=(
            "https://qblox.com/technology/",
            "https://qblox.com/what-is-quantum-computing-control-stack/",
        ),
    ),
    "zhinst_qccs": ControllerProviderProfile(
        key="zhinst_qccs",
        label="Zurich Instruments QCCS",
        default_control_variant="controller_processing",
        dqc_ctrl_postprocess_s=350e-9,
        qec_ctrl_readout_s=1.1e-6,
        qec_decode_s=20.0e-6,
        qec_ctrl_apply_s=0.40e-6,
        max_feedback_hz=1.0 / 350e-9,
        notes="Instrument-internal feedback loop latency can reach roughly 350 ns.",
        sources=(
            "https://www.zhinst.com/americas/en/news-and-events/whitepapers/performance-benchmarks-for-fast-real-time-feedback-control-of-superconducting-qubits",
        ),
    ),
}

_ALIASES = {
    "default": "generic",
    "ibm": "ibm_gen3_dynamic",
    "opx": "qm_opx_plus",
    "opx_plus": "qm_opx_plus",
    "opx1000": "qm_opx_plus",
    "quantum_machines": "qm_opx_plus",
    "qblox": "qblox_cluster",
    "zhinst": "zhinst_qccs",
    "zurich": "zhinst_qccs",
}


def normalize_controller_provider(provider: str) -> str:
    key = provider.strip().lower()
    key = _ALIASES.get(key, key)
    if key not in _PROFILES:
        raise ValueError(f"Unsupported controller provider '{provider}'")
    return key


def controller_provider_profile(provider: str) -> ControllerProviderProfile:
    return _PROFILES[normalize_controller_provider(provider)]


def controller_provider_catalog() -> Dict[str, ControllerProviderProfile]:
    return dict(_PROFILES)


def apply_controller_provider(
    control_runtime: ControlRuntimeModel,
    provider: str,
    *,
    strict_variants: bool = True,
) -> ControlRuntimeModel:
    profile = controller_provider_profile(provider)
    out = replace(control_runtime)
    out.controller_provider = profile.key
    if out.control_variant.strip() == "":
        out.control_variant = profile.default_control_variant

    variant = out.normalize_control_variant()
    if strict_variants and variant not in profile.supports_variants:
        raise ValueError(
            f"Control variant '{variant}' is not supported by provider '{profile.key}'"
        )

    if out.dqc_ctrl_postprocess_s is None and profile.dqc_ctrl_postprocess_s is not None:
        out.dqc_ctrl_postprocess_s = profile.dqc_ctrl_postprocess_s
    if abs(out.dqc_ctrl_stage_extra_s) < 1e-18 and abs(profile.dqc_ctrl_stage_extra_s) > 0.0:
        out.dqc_ctrl_stage_extra_s = profile.dqc_ctrl_stage_extra_s
    if out.qec_ctrl_readout_s is None and profile.qec_ctrl_readout_s is not None:
        out.qec_ctrl_readout_s = profile.qec_ctrl_readout_s
    if out.qec_decode_s is None and profile.qec_decode_s is not None:
        out.qec_decode_s = profile.qec_decode_s
    if out.qec_ctrl_apply_s is None and profile.qec_ctrl_apply_s is not None:
        out.qec_ctrl_apply_s = profile.qec_ctrl_apply_s
    return out


__all__ = [
    "ControllerProviderProfile",
    "apply_controller_provider",
    "controller_provider_catalog",
    "controller_provider_profile",
    "normalize_controller_provider",
]
