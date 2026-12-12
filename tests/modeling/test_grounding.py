from __future__ import annotations

import math

import pytest

from hybridqc.modeling.grounding import GroundingContext, deterministic_uniform
from hybridqc.modeling.simulation import SimulationConfig
from hybridqc.workloads.spec import JobSpec


def test_deterministic_uniform_depends_on_event_identity_not_call_order() -> None:
    event = ("job=17", "round=3", "stage=QEC_SYNDROME_TX", "src=DQC_CTRL", "dst=GPU")
    first = deterministic_uniform(7, event, "normal")
    _ = deterministic_uniform(7, ("job=18", "round=1"), "normal")
    second = deterministic_uniform(7, event, "normal")

    assert first == second
    assert 0.0 <= first < 1.0
    assert deterministic_uniform(7, event + ("payload=4096",), "normal") != first


def test_grounding_context_expected_values_match_profile_means() -> None:
    ctx = GroundingContext.from_config(
        SimulationConfig(
            seed=31,
            grounding_enabled=True,
            grounding_link_profile_by_stage={"QEC_SYNDROME_TX": "mean_link"},
            grounding_link_profiles={
                "mean_link": {
                    "profile_family": "link",
                    "model_kind": "bounded_fractional_with_exponential_tail",
                    "jitter_fraction": 0.20,
                    "tail_probability": 0.50,
                    "tail_multiplier": 2.0,
                    "tail_cap": 1.5,
                    "retry_probability": 0.25,
                    "retry_delay_base_s": 0.004,
                    "registration_overhead_s": 0.001,
                    "callback_marshal_s": 0.002,
                    "callback_unmarshal_s": 0.003,
                }
            },
            grounding_machine_profile_by_stage={"QEC_DECODE": "mean_machine"},
            grounding_machine_profiles={
                "mean_machine": {
                    "profile_family": "machine_regime",
                    "model_kind": "piecewise_slowdown_interval",
                    "slowdown_probability": 0.20,
                    "slowdown_strength": 0.60,
                    "additive_delay_s": 0.010,
                }
            },
            grounding_fault_profile_by_stage={"QEC_DECODE": "mean_fault"},
            grounding_fault_profiles={
                "mean_fault": {
                    "profile_family": "fault",
                    "model_kind": "deterministic_hazard",
                    "hazard_probability": 0.25,
                    "fault_delay_s": 0.040,
                    "default_action": "retry",
                }
            },
        )
    )

    link_expected = (
        10.0
        + 10.0 * 0.20 * 0.5
        + 10.0 * 0.50 * 2.0 * (1.0 - math.exp(-1.5))
        + 0.25 * 0.004
        + 0.001
        + 0.002
        + 0.003
    )
    stage_expected = 10.0 * (1.0 + 0.20 * 0.60 * 0.5) + 0.20 * 0.010 + 0.25 * 0.040

    assert ctx.expected_link_duration(
        stage="QEC_SYNDROME_TX",
        src="DQC_CTRL",
        dst="GPU",
        payload_bytes=1024,
        base_transfer_s=10.0,
    ) == pytest.approx(link_expected)
    assert ctx.expected_stage_duration(
        stage="QEC_DECODE",
        resource="GPU",
        base_duration_s=10.0,
    ) == pytest.approx(stage_expected)


def test_grounding_context_summarizes_large_runs_without_materializing_events() -> None:
    ctx = GroundingContext.from_config(
        SimulationConfig(
            seed=5,
            grounding_enabled=True,
            grounding_link_profile_by_stage={
                "QEC_SYNDROME_TX": "gpu_pcie_h2d_literature_prior_v1"
            },
        )
    )

    summary = ctx.summary()

    assert summary["enabled"] is True
    assert summary["dense_manifest_rows"] == 0
    assert "gpu_pcie_h2d_literature_prior_v1" in summary["link_profiles"]


def test_grounding_qec_round_values_are_order_independent() -> None:
    ctx = GroundingContext.from_config(
        SimulationConfig(
            seed=31,
            grounding_enabled=True,
            grounding_link_profile_by_stage={"QEC_SYNDROME_TX": "test_link"},
            grounding_link_profiles={
                "test_link": {
                    "profile_family": "link",
                    "model_kind": "bounded_fractional_with_exponential_tail",
                    "jitter_fraction": 0.5,
                    "tail_probability": 0.0,
                }
            },
            grounding_machine_profile_by_stage={"QEC_DECODE": "test_machine"},
            grounding_machine_profiles={
                "test_machine": {
                    "profile_family": "machine_regime",
                    "model_kind": "fixed_multiplier",
                    "duration_multiplier": 1.25,
                    "additive_delay_s": 0.0002,
                }
            },
            grounding_fault_profile_by_stage={"QEC_DECODE": "test_fault"},
            grounding_fault_profiles={
                "test_fault": {
                    "profile_family": "fault",
                    "model_kind": "deterministic_hazard",
                    "hazard_probability": 0.5,
                    "fault_delay_s": 0.0003,
                    "default_action": "retry",
                }
            },
        )
    )

    def round_contribution(round_idx: int) -> tuple[float, float]:
        job = JobSpec(job_id=7)
        job.meta["qec_rounds_done"] = round_idx
        link_s, _ = ctx.apply_link(
            job=job,
            stage="QEC_SYNDROME_TX",
            src="DQC_CTRL",
            dst="GPU",
            payload_bytes=4096,
            base_transfer_s=2e-6,
            now_s=round_idx * 1e-6,
        )
        decode_s, _ = ctx.apply_stage(
            job=job,
            stage="QEC_DECODE",
            resource="GPU",
            base_duration_s=5e-6,
            now_s=round_idx * 1e-6,
        )
        return link_s, decode_s

    explicit_total = sum(sum(round_contribution(r)) for r in range(32))
    reverse_total = sum(sum(round_contribution(r)) for r in reversed(range(32)))

    assert reverse_total == pytest.approx(explicit_total, rel=0.0, abs=1e-18)
