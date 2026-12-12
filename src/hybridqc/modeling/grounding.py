"""Deterministic literature-prior grounding for HybridQC execution models.

The grounding layer intentionally avoids runtime RNG state. All perturbations are
stable functions of a seed, event identity, and profile parameters.
"""

from __future__ import annotations

import hashlib
import math
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from typing import Any

from hybridqc.modeling.workload import Device, JobSpec, Stage

_UINT64_SCALE = float(1 << 64)


def _parts_to_bytes(seed: int, parts: Iterable[object], salt: str) -> bytes:
    text = "|".join([f"seed={int(seed)}", *(str(p) for p in parts), f"salt={salt}"])
    return text.encode("utf-8")


def deterministic_uniform(seed: int, parts: Iterable[object], salt: str = "") -> float:
    """Return a stable deterministic value in [0, 1) for an event identity."""

    digest = hashlib.blake2b(_parts_to_bytes(seed, parts, salt), digest_size=8).digest()
    return int.from_bytes(digest, "big", signed=False) / _UINT64_SCALE


def _float_value(data: Mapping[str, Any], key: str, default: float) -> float:
    try:
        return float(data.get(key, default))
    except (TypeError, ValueError):
        return float(default)


def _str_value(data: Mapping[str, Any], key: str, default: str = "") -> str:
    value = data.get(key, default)
    return str(value if value is not None else default)


def _merged_profiles(
    defaults: Mapping[str, Mapping[str, Any]],
    overrides: Mapping[str, Mapping[str, Any]] | None,
) -> dict[str, dict[str, Any]]:
    merged = {str(k): dict(v) for k, v in defaults.items()}
    for key, value in dict(overrides or {}).items():
        profile = dict(value)
        profile.setdefault("profile_id", str(key))
        merged[str(key)] = profile
    return merged


def default_link_profiles() -> dict[str, dict[str, Any]]:
    return {
        "gpu_pcie_h2d_literature_prior_v1": {
            "profile_id": "gpu_pcie_h2d_literature_prior_v1",
            "profile_family": "link",
            "value_source": "literature_prior",
            "evidence_level": "structural_prior",
            "model_kind": "bounded_fractional_with_exponential_tail",
            "jitter_fraction": 0.05,
            "tail_probability": 0.0005,
            "tail_multiplier": 4.0,
            "tail_cap": 8.0,
            "retry_probability": 0.0,
            "retry_delay_base_s": 0.0,
        },
        "gpu_pcie_d2h_literature_prior_v1": {
            "profile_id": "gpu_pcie_d2h_literature_prior_v1",
            "profile_family": "link",
            "value_source": "literature_prior",
            "evidence_level": "structural_prior",
            "model_kind": "bounded_fractional_with_exponential_tail",
            "jitter_fraction": 0.05,
            "tail_probability": 0.0005,
            "tail_multiplier": 4.0,
            "tail_cap": 8.0,
            "retry_probability": 0.0,
            "retry_delay_base_s": 0.0,
        },
        "gpu_nvlink_p2p_literature_prior_v1": {
            "profile_id": "gpu_nvlink_p2p_literature_prior_v1",
            "profile_family": "link",
            "value_source": "literature_prior",
            "evidence_level": "structural_prior",
            "model_kind": "bounded_fractional_with_exponential_tail",
            "jitter_fraction": 0.02,
            "tail_probability": 0.0002,
            "tail_multiplier": 3.0,
            "tail_cap": 6.0,
        },
        "gpu_nvswitch_p2p_literature_prior_v1": {
            "profile_id": "gpu_nvswitch_p2p_literature_prior_v1",
            "profile_family": "link",
            "value_source": "literature_prior",
            "evidence_level": "structural_prior",
            "model_kind": "bounded_fractional_with_exponential_tail",
            "jitter_fraction": 0.025,
            "tail_probability": 0.0002,
            "tail_multiplier": 3.0,
            "tail_cap": 6.0,
            "route_multiplier": 1.0,
        },
        "gpu_gpudirect_rdma_literature_prior_v1": {
            "profile_id": "gpu_gpudirect_rdma_literature_prior_v1",
            "profile_family": "link",
            "value_source": "literature_prior",
            "evidence_level": "structural_prior",
            "model_kind": "bounded_fractional_with_exponential_tail",
            "registration_overhead_s": 0.0,
            "jitter_fraction": 0.08,
            "tail_probability": 0.001,
            "tail_multiplier": 5.0,
            "tail_cap": 10.0,
        },
        "hpc_slingshot_literature_prior_v1": {
            "profile_id": "hpc_slingshot_literature_prior_v1",
            "profile_family": "link",
            "value_source": "literature_prior",
            "evidence_level": "structural_prior",
            "model_kind": "two_state_congestion",
            "jitter_fraction": 0.10,
            "tail_probability": 0.001,
            "tail_multiplier": 8.0,
            "tail_cap": 12.0,
            "episode_bucket_s": 60.0,
            "episode_probability": 0.02,
            "congestion_jitter_multiplier": 4.0,
            "congestion_tail_multiplier": 10.0,
        },
        "hpc_infiniband_rdma_literature_prior_v1": {
            "profile_id": "hpc_infiniband_rdma_literature_prior_v1",
            "profile_family": "link",
            "value_source": "literature_prior",
            "evidence_level": "structural_prior",
            "model_kind": "bounded_fractional_with_exponential_tail",
            "jitter_fraction": 0.06,
            "tail_probability": 0.0008,
            "tail_multiplier": 5.0,
            "tail_cap": 10.0,
        },
        "ethernet_tcp_udp_tail_literature_prior_v1": {
            "profile_id": "ethernet_tcp_udp_tail_literature_prior_v1",
            "profile_family": "link",
            "value_source": "literature_prior",
            "evidence_level": "structural_prior",
            "model_kind": "bounded_fractional_with_exponential_tail",
            "jitter_fraction": 0.20,
            "tail_probability": 0.005,
            "tail_multiplier": 12.0,
            "tail_cap": 20.0,
        },
        "nvqlink_callback_literature_prior_v1": {
            "profile_id": "nvqlink_callback_literature_prior_v1",
            "profile_family": "link",
            "value_source": "literature_prior",
            "evidence_level": "measured_example_prior",
            "model_kind": "callback_path_with_deadline_tail",
            "callback_marshal_s": 0.0,
            "callback_unmarshal_s": 0.0,
            "jitter_fraction": 0.05,
            "tail_probability": 0.0005,
            "tail_multiplier": 4.0,
            "tail_cap": 8.0,
            "deadline_s": 0.0,
        },
    }


def default_machine_profiles() -> dict[str, dict[str, Any]]:
    return {
        "performance_regime_drift_literature_prior_v1": {
            "profile_id": "performance_regime_drift_literature_prior_v1",
            "profile_family": "machine_regime",
            "value_source": "literature_prior",
            "evidence_level": "structural_prior",
            "model_kind": "piecewise_slowdown_interval",
            "regime_bucket_s": 60.0,
            "slowdown_probability": 0.02,
            "slowdown_strength": 0.10,
            "additive_delay_s": 0.0,
        },
        "thermal_power_slowdown_literature_prior_v1": {
            "profile_id": "thermal_power_slowdown_literature_prior_v1",
            "profile_family": "machine_regime",
            "value_source": "literature_prior",
            "evidence_level": "structural_prior",
            "model_kind": "piecewise_slowdown_interval",
            "regime_bucket_s": 60.0,
            "slowdown_probability": 0.05,
            "slowdown_strength": 0.20,
            "additive_delay_s": 0.0,
            "normal_temperature_c": 65.0,
            "thermal_delta_c": 20.0,
            "nominal_sm_clock_mhz": 1410.0,
            "nominal_mem_clock_mhz": 1215.0,
        },
        "os_network_noise_literature_prior_v1": {
            "profile_id": "os_network_noise_literature_prior_v1",
            "profile_family": "machine_regime",
            "value_source": "literature_prior",
            "evidence_level": "structural_prior",
            "model_kind": "additive_delay_burst",
            "regime_bucket_s": 10.0,
            "slowdown_probability": 0.02,
            "duration_multiplier": 1.0,
            "additive_delay_s": 0.0001,
        },
        "campaign_scale_efficiency_literature_prior_v1": {
            "profile_id": "campaign_scale_efficiency_literature_prior_v1",
            "profile_family": "machine_regime",
            "value_source": "literature_prior",
            "evidence_level": "rate_prior",
            "model_kind": "fixed_multiplier",
            "duration_multiplier": 1.0,
            "additive_delay_s": 0.0,
        },
        "semiconductor_exposure_tracking_prior_v1": {
            "profile_id": "semiconductor_exposure_tracking_prior_v1",
            "profile_family": "machine_regime",
            "value_source": "literature_prior",
            "evidence_level": "structural_prior",
            "model_kind": "metadata_only",
            "duration_multiplier": 1.0,
            "additive_delay_s": 0.0,
        },
    }


def default_fault_profiles() -> dict[str, dict[str, Any]]:
    names = {
        "gpu_correctable_memory_error_state_literature_prior_v1": "annotate",
        "gpu_uncorrectable_memory_failure_literature_prior_v1": "fail",
        "gpu_xid_reset_retry_literature_prior_v1": "retry",
        "gpu_nvlink_error_literature_prior_v1": "retry",
        "gpu_job_failure_hazard_literature_prior_v1": "retry",
        "host_dram_error_state_literature_prior_v1": "annotate",
        "storage_artifact_corruption_literature_prior_v1": "corrupt_artifact",
        "node_drain_recovery_literature_prior_v1": "drain",
    }
    return {
        name: {
            "profile_id": name,
            "profile_family": "fault",
            "value_source": "literature_prior",
            "evidence_level": "rate_prior",
            "model_kind": "deterministic_hazard",
            "hazard_rate_per_resource_hour": 0.0,
            "fault_delay_s": 0.0,
            "job_failure_probability": 0.0,
            "default_action": action,
        }
        for name, action in names.items()
    }


@dataclass
class GroundingContext:
    enabled: bool = False
    seed: int = 0
    link_profiles: dict[str, dict[str, Any]] = field(default_factory=default_link_profiles)
    machine_profiles: dict[str, dict[str, Any]] = field(default_factory=default_machine_profiles)
    fault_profiles: dict[str, dict[str, Any]] = field(default_factory=default_fault_profiles)
    link_profile_by_stage: dict[str, str] = field(default_factory=dict)
    machine_profile_by_stage: dict[str, str] = field(default_factory=dict)
    machine_profile_by_resource: dict[str, str] = field(default_factory=dict)
    fault_profile_by_stage: dict[str, str] = field(default_factory=dict)
    fault_profile_by_resource: dict[str, str] = field(default_factory=dict)

    @classmethod
    def from_config(cls, cfg: object) -> GroundingContext:
        grounding_seed = getattr(cfg, "grounding_seed", None)
        seed_value = getattr(cfg, "seed", 0) if grounding_seed is None else grounding_seed
        seed = int(seed_value)
        return cls(
            enabled=bool(getattr(cfg, "grounding_enabled", False)),
            seed=seed,
            link_profiles=_merged_profiles(
                default_link_profiles(), getattr(cfg, "grounding_link_profiles", {})
            ),
            machine_profiles=_merged_profiles(
                default_machine_profiles(), getattr(cfg, "grounding_machine_profiles", {})
            ),
            fault_profiles=_merged_profiles(
                default_fault_profiles(), getattr(cfg, "grounding_fault_profiles", {})
            ),
            link_profile_by_stage=dict(getattr(cfg, "grounding_link_profile_by_stage", {}) or {}),
            machine_profile_by_stage=dict(
                getattr(cfg, "grounding_machine_profile_by_stage", {}) or {}
            ),
            machine_profile_by_resource=dict(
                getattr(cfg, "grounding_machine_profile_by_resource", {}) or {}
            ),
            fault_profile_by_stage=dict(getattr(cfg, "grounding_fault_profile_by_stage", {}) or {}),
            fault_profile_by_resource=dict(
                getattr(cfg, "grounding_fault_profile_by_resource", {}) or {}
            ),
        )

    def summary(self) -> dict[str, Any]:
        return {
            "enabled": bool(self.enabled),
            "seed": int(self.seed),
            "dense_manifest_rows": 0,
            "link_profiles": sorted(self.link_profiles),
            "machine_profiles": sorted(self.machine_profiles),
            "fault_profiles": sorted(self.fault_profiles),
        }

    def link_profile_id_for_event(self, stage: Stage, src: Device, dst: Device) -> str:
        if stage in self.link_profile_by_stage:
            return str(self.link_profile_by_stage[stage])
        src_s = str(src).upper()
        dst_s = str(dst).upper()
        if "GPU" in dst_s and "GPU" not in src_s:
            return "gpu_pcie_h2d_literature_prior_v1"
        if "GPU" in src_s and "GPU" not in dst_s:
            return "gpu_pcie_d2h_literature_prior_v1"
        if "GPU" in src_s and "GPU" in dst_s:
            return "gpu_nvlink_p2p_literature_prior_v1"
        if stage in ("SEND_QA", "RECV_QA", "SEND_DQC", "RECV_DQC"):
            return "nvqlink_callback_literature_prior_v1"
        return ""

    def apply_link(
        self,
        *,
        job: JobSpec,
        stage: Stage,
        src: Device,
        dst: Device,
        payload_bytes: int,
        base_transfer_s: float,
        now_s: float,
    ) -> tuple[float, dict[str, Any] | None]:
        if not self.enabled:
            return base_transfer_s, None
        profile_id = self.link_profile_id_for_event(stage, src, dst)
        profile = self.link_profiles.get(profile_id)
        if not profile:
            return base_transfer_s, None
        round_idx = int((job.meta or {}).get("qec_rounds_done", 0))
        event_key = (
            f"job={int(job.job_id)}",
            f"round={round_idx}",
            f"stage={stage}",
            f"src={src}",
            f"dst={dst}",
            f"payload={int(payload_bytes)}",
        )
        base = max(0.0, float(base_transfer_s))
        jitter_fraction = max(0.0, _float_value(profile, "jitter_fraction", 0.0))
        normal_u = deterministic_uniform(self.seed, event_key, "link_normal")
        normal_jitter_s = base * jitter_fraction * normal_u

        tail_probability = min(1.0, max(0.0, _float_value(profile, "tail_probability", 0.0)))
        tail_u = deterministic_uniform(self.seed, event_key, "link_tail_event")
        tail_event = tail_u < tail_probability
        tail_jitter_s = 0.0
        if tail_event:
            exp_u = min(1.0 - 1e-15, deterministic_uniform(self.seed, event_key, "link_tail_size"))
            tail_cap = max(0.0, _float_value(profile, "tail_cap", 8.0))
            tail_multiplier = max(0.0, _float_value(profile, "tail_multiplier", 1.0))
            tail_jitter_s = base * tail_multiplier * min(-math.log(1.0 - exp_u), tail_cap)

        retry_probability = min(1.0, max(0.0, _float_value(profile, "retry_probability", 0.0)))
        retry_event = deterministic_uniform(self.seed, event_key, "link_retry") < retry_probability
        retry_count = 1 if retry_event else 0
        retry_delay_s = retry_count * max(0.0, _float_value(profile, "retry_delay_base_s", 0.0))

        final_s = base + normal_jitter_s + tail_jitter_s + retry_delay_s
        trace = {
            "profile_id": str(profile.get("profile_id", profile_id)),
            "value_source": _str_value(profile, "value_source", "literature_prior"),
            "model_kind": _str_value(
                profile, "model_kind", "bounded_fractional_with_exponential_tail"
            ),
            "base_transfer_s": base,
            "normal_jitter_s": normal_jitter_s,
            "tail_event": bool(tail_event),
            "tail_jitter_s": tail_jitter_s,
            "retry_count": retry_count,
            "retry_delay_s": retry_delay_s,
            "final_transfer_s": final_s,
            "generation_method": "deterministic_parametric_hash",
            "dense_manifest_rows": 0,
        }
        if _float_value(profile, "registration_overhead_s", 0.0) > 0.0:
            overhead = max(0.0, _float_value(profile, "registration_overhead_s", 0.0))
            trace["registration_overhead_s"] = overhead
            final_s += overhead
            trace["final_transfer_s"] = final_s
        if _float_value(profile, "callback_marshal_s", 0.0) or _float_value(
            profile, "callback_unmarshal_s", 0.0
        ):
            overhead = max(0.0, _float_value(profile, "callback_marshal_s", 0.0)) + max(
                0.0, _float_value(profile, "callback_unmarshal_s", 0.0)
            )
            trace["callback_overhead_s"] = overhead
            final_s += overhead
            trace["final_transfer_s"] = final_s
        return final_s, trace

    def expected_link_duration(
        self,
        *,
        stage: Stage,
        src: Device,
        dst: Device,
        payload_bytes: int,
        base_transfer_s: float,
    ) -> float:
        if not self.enabled:
            return max(0.0, float(base_transfer_s))
        profile_id = self.link_profile_id_for_event(stage, src, dst)
        profile = self.link_profiles.get(profile_id)
        if not profile:
            return max(0.0, float(base_transfer_s))
        base = max(0.0, float(base_transfer_s))
        jitter_fraction = max(0.0, _float_value(profile, "jitter_fraction", 0.0))
        tail_probability = min(1.0, max(0.0, _float_value(profile, "tail_probability", 0.0)))
        tail_cap = max(0.0, _float_value(profile, "tail_cap", 8.0))
        tail_multiplier = max(0.0, _float_value(profile, "tail_multiplier", 1.0))
        retry_probability = min(1.0, max(0.0, _float_value(profile, "retry_probability", 0.0)))
        expected = base
        expected += base * jitter_fraction * 0.5
        expected += base * tail_probability * tail_multiplier * (1.0 - math.exp(-tail_cap))
        expected += retry_probability * max(0.0, _float_value(profile, "retry_delay_base_s", 0.0))
        expected += max(0.0, _float_value(profile, "registration_overhead_s", 0.0))
        expected += max(0.0, _float_value(profile, "callback_marshal_s", 0.0))
        expected += max(0.0, _float_value(profile, "callback_unmarshal_s", 0.0))
        return max(0.0, expected)

    def machine_profile_id_for_event(self, stage: Stage, resource: Device) -> str:
        if stage in self.machine_profile_by_stage:
            return str(self.machine_profile_by_stage[stage])
        if resource in self.machine_profile_by_resource:
            return str(self.machine_profile_by_resource[resource])
        return ""

    def apply_stage(
        self,
        *,
        job: JobSpec,
        stage: Stage,
        resource: Device,
        base_duration_s: float,
        now_s: float,
    ) -> tuple[float, dict[str, Any]]:
        if not self.enabled:
            return base_duration_s, {}
        duration = max(0.0, float(base_duration_s))
        trace: dict[str, Any] = {}

        machine_id = self.machine_profile_id_for_event(stage, resource)
        machine = self.machine_profiles.get(machine_id) if machine_id else None
        if machine:
            duration, machine_trace = self._apply_machine_profile(
                profile_id=machine_id,
                profile=machine,
                job=job,
                stage=stage,
                resource=resource,
                base_duration_s=duration,
                now_s=now_s,
            )
            trace["machine"] = machine_trace

        fault_id = self.fault_profile_id_for_event(stage, resource)
        fault = self.fault_profiles.get(fault_id) if fault_id else None
        if fault:
            delay_s, fault_trace = self._fault_delay(
                profile_id=fault_id,
                profile=fault,
                job=job,
                stage=stage,
                resource=resource,
                now_s=now_s,
                exposure_s=max(duration, 1e-12),
            )
            duration += delay_s
            trace["fault"] = fault_trace

        if trace:
            trace["final_duration_s"] = duration
        return duration, trace

    def expected_stage_duration(
        self,
        *,
        stage: Stage,
        resource: Device,
        base_duration_s: float,
    ) -> float:
        if not self.enabled:
            return max(0.0, float(base_duration_s))
        duration = max(0.0, float(base_duration_s))
        machine_id = self.machine_profile_id_for_event(stage, resource)
        machine = self.machine_profiles.get(machine_id) if machine_id else None
        if machine:
            model = _str_value(machine, "model_kind", "piecewise_slowdown_interval")
            additive = max(0.0, _float_value(machine, "additive_delay_s", 0.0))
            if model == "fixed_multiplier":
                multiplier = max(0.0, _float_value(machine, "duration_multiplier", 1.0))
                duration = duration * multiplier + additive
            elif model != "metadata_only":
                probability = min(1.0, max(0.0, _float_value(machine, "slowdown_probability", 0.0)))
                strength = max(0.0, _float_value(machine, "slowdown_strength", 0.0))
                duration = duration * (1.0 + probability * strength * 0.5) + probability * additive
        fault_id = self.fault_profile_id_for_event(stage, resource)
        fault = self.fault_profiles.get(fault_id) if fault_id else None
        if fault:
            if "hazard_probability" in fault:
                probability = min(1.0, max(0.0, _float_value(fault, "hazard_probability", 0.0)))
            else:
                rate_h = max(0.0, _float_value(fault, "hazard_rate_per_resource_hour", 0.0))
                probability = 1.0 - math.exp(-(rate_h / 3600.0) * max(0.0, duration))
            action = _str_value(fault, "default_action", "annotate").strip().lower()
            if action == "retry":
                duration += probability * max(0.0, _float_value(fault, "fault_delay_s", 0.0))
        return max(0.0, duration)

    def _apply_machine_profile(
        self,
        *,
        profile_id: str,
        profile: Mapping[str, Any],
        job: JobSpec,
        stage: Stage,
        resource: Device,
        base_duration_s: float,
        now_s: float,
    ) -> tuple[float, dict[str, Any]]:
        model = _str_value(profile, "model_kind", "piecewise_slowdown_interval")
        event_key = (f"job={int(job.job_id)}", f"stage={stage}", f"resource={resource}")
        multiplier = 1.0
        additive_delay_s = max(0.0, _float_value(profile, "additive_delay_s", 0.0))
        active = True
        if model == "fixed_multiplier":
            multiplier = max(0.0, _float_value(profile, "duration_multiplier", 1.0))
        elif model == "metadata_only":
            multiplier = 1.0
            additive_delay_s = 0.0
        else:
            bucket_s = max(1e-12, _float_value(profile, "regime_bucket_s", 60.0))
            bucket_id = math.floor(max(0.0, float(now_s)) / bucket_s)
            probability = min(1.0, max(0.0, _float_value(profile, "slowdown_probability", 0.0)))
            active = (
                deterministic_uniform(
                    self.seed,
                    (*event_key, f"bucket={bucket_id}"),
                    "machine_active",
                )
                < probability
            )
            if active:
                strength = max(0.0, _float_value(profile, "slowdown_strength", 0.0))
                u = deterministic_uniform(
                    self.seed,
                    (*event_key, f"bucket={bucket_id}"),
                    "machine_strength",
                )
                multiplier = 1.0 + strength * u
            else:
                multiplier = 1.0
                additive_delay_s = 0.0
        final_s = base_duration_s * multiplier + additive_delay_s
        trace = {
            "profile_id": str(profile.get("profile_id", profile_id)),
            "value_source": _str_value(profile, "value_source", "literature_prior"),
            "model_kind": model,
            "active": bool(active),
            "duration_multiplier": multiplier,
            "additive_delay_s": additive_delay_s,
            "base_duration_s": base_duration_s,
            "final_duration_s": final_s,
            "generation_method": "deterministic_interval_hash",
        }
        for key in (
            "temperature_c",
            "power_w",
            "power_limit_w",
            "sm_clock_mhz",
            "mem_clock_mhz",
            "throttle_reason",
        ):
            if key in profile:
                trace[key] = profile[key]
        return final_s, trace

    def fault_profile_id_for_event(self, stage: Stage, resource: Device) -> str:
        if stage in self.fault_profile_by_stage:
            return str(self.fault_profile_by_stage[stage])
        if resource in self.fault_profile_by_resource:
            return str(self.fault_profile_by_resource[resource])
        return ""

    def _fault_delay(
        self,
        *,
        profile_id: str,
        profile: Mapping[str, Any],
        job: JobSpec,
        stage: Stage,
        resource: Device,
        now_s: float,
        exposure_s: float,
    ) -> tuple[float, dict[str, Any]]:
        if "hazard_probability" in profile:
            probability = min(1.0, max(0.0, _float_value(profile, "hazard_probability", 0.0)))
        else:
            rate_h = max(0.0, _float_value(profile, "hazard_rate_per_resource_hour", 0.0))
            probability = 1.0 - math.exp(-(rate_h / 3600.0) * max(0.0, exposure_s))
        event_key = (
            f"job={int(job.job_id)}",
            f"stage={stage}",
            f"resource={resource}",
            f"bucket={math.floor(max(0.0, now_s))}",
        )
        event_occurs = (
            deterministic_uniform(self.seed, event_key, f"fault:{profile_id}") < probability
        )
        action = _str_value(profile, "default_action", "annotate").strip().lower()
        delay_s = 0.0
        if event_occurs and action == "retry":
            delay_s = max(0.0, _float_value(profile, "fault_delay_s", 0.0))
        trace = {
            "profile_id": str(profile.get("profile_id", profile_id)),
            "value_source": _str_value(profile, "value_source", "literature_prior"),
            "model_kind": _str_value(profile, "model_kind", "deterministic_hazard"),
            "event_occurs": bool(event_occurs),
            "hazard_probability": probability,
            "default_action": action,
            "fault_delay_s": delay_s,
            "retryable": action == "retry",
            "job_failed": bool(event_occurs and action == "fail"),
            "node_drained": bool(event_occurs and action == "drain"),
            "generation_method": "deterministic_hazard_hash",
        }
        return delay_s, trace


__all__ = [
    "GroundingContext",
    "default_fault_profiles",
    "default_link_profiles",
    "default_machine_profiles",
    "deterministic_uniform",
]
