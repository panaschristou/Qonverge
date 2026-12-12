from __future__ import annotations

import math

import pytest

from hybridqc.hcu.runtime_profiles import DWaveQAModel, IBMDQCModel
from hybridqc.hcu.topology import make_default_hcu_graph
from hybridqc.simulator.engine import FIFOPolicy, HCUGraphSim, SimConfig
from hybridqc.simulator.grounding import (
    GroundingContext,
    deterministic_uniform,
)
from hybridqc.simulator.workloads.spec import JobSpec
from hybridqc.subroutines.qec import QECConfig, qec_decode_time_s


def _run_one_job(*, cfg: SimConfig, job: JobSpec) -> HCUGraphSim:
    sim = HCUGraphSim(
        graph=make_default_hcu_graph(cpu_num_devices=1, gpu_num_devices=1),
        qa_model=DWaveQAModel(),
        dqc_model=IBMDQCModel(subjob_overhead_s=0.0),
        policy=FIFOPolicy(),
        cfg=cfg,
        qec=QECConfig(enabled=False),
    )
    sim.schedule_job_arrival(job)
    sim.run()
    return sim


def _run_qec_jobs(*, n: int, cfg: SimConfig, qec: QECConfig) -> tuple[HCUGraphSim, list[JobSpec]]:
    sim = HCUGraphSim(
        graph=make_default_hcu_graph(cpu_num_devices=1, gpu_num_devices=1),
        qa_model=DWaveQAModel(),
        dqc_model=IBMDQCModel(subjob_overhead_s=0.0),
        policy=FIFOPolicy(),
        cfg=cfg,
        qec=qec,
    )
    jobs = [
        JobSpec(
            job_id=i + 1,
            arrive_time_s=0.0,
            pipeline=("DQC",),
            dqc_circuit_len_us=2.0,
            dqc_num_circuits=1,
            dqc_shots=1,
            dqc_logical_qubits=2,
            classical_mem_gb=0.01,
        )
        for i in range(n)
    ]
    for job in jobs:
        sim.schedule_job_arrival(job)
    sim.run()
    return sim, jobs


def _qec_trace_signature(sim: HCUGraphSim) -> tuple[tuple[object, ...], ...]:
    rows = []
    for job_id, entries in sorted(sim.job_task_log.items()):
        for entry in sorted(entries, key=lambda e: (float(e["start_s"]), str(e["stage"]))):
            if not str(entry["stage"]).startswith("QEC"):
                continue
            grounding = entry.get("grounding", {})
            link = grounding.get("link", {}) if isinstance(grounding, dict) else {}
            machine = grounding.get("machine", {}) if isinstance(grounding, dict) else {}
            fault = grounding.get("fault", {}) if isinstance(grounding, dict) else {}
            rows.append(
                (
                    job_id,
                    entry["stage"],
                    entry["device"],
                    round(float(entry["duration_s"]), 18),
                    link.get("profile_id", ""),
                    round(float(link.get("normal_jitter_s", 0.0)), 18),
                    bool(link.get("tail_event", False)),
                    int(link.get("retry_count", 0)),
                    machine.get("profile_id", ""),
                    round(float(machine.get("duration_multiplier", 1.0)), 18),
                    round(float(machine.get("additive_delay_s", 0.0)), 18),
                    fault.get("profile_id", ""),
                    bool(fault.get("event_occurs", False)),
                    round(float(fault.get("fault_delay_s", 0.0)), 18),
                )
            )
    return tuple(rows)


def _small_synthetic_qec(*, decode_device: str = "GPU") -> QECConfig:
    return QECConfig(
        enabled=True,
        model="full_stage",
        mode="blocking",
        full_stage_executor="explicit",
        rounds=2,
        decoder="mwpm",
        code_family="surface_rotated",
        code_distance=3,
        decode_device=decode_device,
        calibration_version="off",
        decode_batch_syndromes=8,
        syndrome_bytes=1024,
        feedback_bytes=512,
        ctrl_readout_s=1e-6,
        ctrl_apply_s=1e-6,
        physical_error=0.001,
    )


def test_deterministic_uniform_depends_on_event_identity_not_call_order() -> None:
    event = ("job=17", "round=3", "stage=QEC_SYNDROME_TX", "src=DQC_CTRL", "dst=GPU")
    first = deterministic_uniform(7, event, "normal")
    _ = deterministic_uniform(7, ("job=18", "round=1"), "normal")
    second = deterministic_uniform(7, event, "normal")

    assert first == second
    assert 0.0 <= first < 1.0
    assert deterministic_uniform(7, event + ("payload=4096",), "normal") != first


def test_link_grounding_adds_deterministic_transfer_delay_without_dense_manifest() -> None:
    cfg = SimConfig(
        seed=11,
        grounding_enabled=True,
        grounding_link_profile_by_stage={"SEND_DQC": "test_pcie_h2d"},
        grounding_link_profiles={
            "test_pcie_h2d": {
                "profile_family": "link",
                "model_kind": "bounded_fractional_with_exponential_tail",
                "jitter_fraction": 1.0,
                "tail_probability": 0.0,
            }
        },
    )
    job = JobSpec(
        job_id=1,
        pipeline=("SEND_DQC",),
        dqc_in_bytes=65_536,
    )

    base = _run_one_job(cfg=SimConfig(seed=11), job=JobSpec(job_id=1, pipeline=("SEND_DQC",), dqc_in_bytes=65_536))
    grounded = _run_one_job(cfg=cfg, job=job)

    base_send = base.job_task_log[1][0]
    grounded_send = grounded.job_task_log[1][0]

    assert grounded_send["duration_s"] > base_send["duration_s"]
    assert grounded_send["grounding"]["link"]["profile_id"] == "test_pcie_h2d"
    assert grounded_send["grounding"]["link"]["dense_manifest_rows"] == 0
    assert grounded_send["grounding"]["link"]["normal_jitter_s"] > 0.0


def test_machine_and_fault_grounding_are_replay_stable_for_stage_duration() -> None:
    cfg = SimConfig(
        seed=23,
        grounding_enabled=True,
        grounding_machine_profile_by_resource={"GPU": "test_gpu_slowdown"},
        grounding_machine_profiles={
            "test_gpu_slowdown": {
                "profile_family": "machine_regime",
                "model_kind": "fixed_multiplier",
                "duration_multiplier": 1.5,
                "additive_delay_s": 0.002,
            }
        },
        grounding_fault_profile_by_stage={"PRE": "test_retry_fault"},
        grounding_fault_profiles={
            "test_retry_fault": {
                "profile_family": "fault",
                "model_kind": "deterministic_hazard",
                "hazard_probability": 1.0,
                "fault_delay_s": 0.003,
                "default_action": "retry",
            }
        },
    )
    job = JobSpec(
        job_id=3,
        pipeline=("PRE",),
        classical_devices={"PRE": "GPU"},
        t_pre_cpu_s=0.010,
        t_pre_gpu_s=0.010,
    )

    sim_a = _run_one_job(cfg=cfg, job=job)
    sim_b = _run_one_job(
        cfg=cfg,
        job=JobSpec(
            job_id=3,
            pipeline=("PRE",),
            classical_devices={"PRE": "GPU"},
            t_pre_cpu_s=0.010,
            t_pre_gpu_s=0.010,
        ),
    )

    entry_a = sim_a.job_task_log[3][0]
    entry_b = sim_b.job_task_log[3][0]

    assert entry_a["duration_s"] == pytest.approx(0.010 * 1.5 + 0.002 + 0.003)
    assert entry_b["duration_s"] == pytest.approx(entry_a["duration_s"])
    assert entry_a["grounding"]["machine"]["profile_id"] == "test_gpu_slowdown"
    assert entry_a["grounding"]["fault"]["profile_id"] == "test_retry_fault"
    assert entry_a["grounding"]["fault"]["event_occurs"] is True


def test_grounding_context_expected_values_match_profile_means() -> None:
    ctx = GroundingContext.from_config(
        SimConfig(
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
        SimConfig(
            seed=5,
            grounding_enabled=True,
            grounding_link_profile_by_stage={"QEC_SYNDROME_TX": "gpu_pcie_h2d_literature_prior_v1"},
        )
    )

    summary = ctx.summary()

    assert summary["enabled"] is True
    assert summary["dense_manifest_rows"] == 0
    assert "gpu_pcie_h2d_literature_prior_v1" in summary["link_profiles"]


@pytest.mark.parametrize("n", [1, 2])
@pytest.mark.parametrize("decode_device", ["CPU", "GPU", "QEC_DEDICATED"])
def test_grounded_qec_resource_profiles_run_end_to_end_without_jitter(n: int, decode_device: str) -> None:
    sim, jobs = _run_qec_jobs(
        n=n,
        cfg=SimConfig(seed=101),
        qec=_small_synthetic_qec(decode_device=decode_device),
    )

    assert len(sim.job_end) == n
    for job in jobs:
        qec_entries = [entry for entry in sim.job_task_log[job.job_id] if str(entry["stage"]).startswith("QEC")]
        assert [entry["stage"] for entry in qec_entries].count("QEC_DECODE") == 2
        assert all("grounding" not in entry for entry in qec_entries)
        assert job.meta["qec_rounds_done"] == 2
        assert job.meta["qec_pending"] == 0
        assert job.meta["qec_decode_runs"] == 2
        assert "qec_calibration_source" not in job.meta
        decode_devices = {entry["device"] for entry in qec_entries if entry["stage"] == "QEC_DECODE"}
        assert decode_devices == {decode_device}


@pytest.mark.parametrize(
    "manifest",
    [
        {
            "grounding_link_profile_by_stage": {
                "QEC_SYNDROME_TX": "manifest_a_h2d_tail",
                "QEC_FEEDBACK_TX": "manifest_a_d2h_retry",
            },
            "grounding_link_profiles": {
                "manifest_a_h2d_tail": {
                    "profile_family": "link",
                    "model_kind": "bounded_fractional_with_exponential_tail",
                    "jitter_fraction": 0.10,
                    "tail_probability": 1.0,
                    "tail_multiplier": 2.0,
                    "tail_cap": 1.0,
                },
                "manifest_a_d2h_retry": {
                    "profile_family": "link",
                    "model_kind": "bounded_fractional_with_exponential_tail",
                    "jitter_fraction": 0.04,
                    "tail_probability": 0.0,
                    "retry_probability": 1.0,
                    "retry_delay_base_s": 2e-6,
                },
            },
            "grounding_machine_profile_by_stage": {"QEC_DECODE": "manifest_a_gpu_decay"},
            "grounding_machine_profiles": {
                "manifest_a_gpu_decay": {
                    "profile_family": "machine_regime",
                    "model_kind": "fixed_multiplier",
                    "duration_multiplier": 1.4,
                    "additive_delay_s": 1e-6,
                }
            },
            "grounding_fault_profile_by_stage": {"QEC_DECODE": "manifest_a_retry_fault"},
            "grounding_fault_profiles": {
                "manifest_a_retry_fault": {
                    "profile_family": "fault",
                    "model_kind": "deterministic_hazard",
                    "hazard_probability": 1.0,
                    "fault_delay_s": 3e-6,
                    "default_action": "retry",
                }
            },
        },
        {
            "grounding_link_profile_by_stage": {
                "QEC_SYNDROME_TX": "manifest_b_h2d_jitter",
                "QEC_FEEDBACK_TX": "manifest_b_d2h_tail",
            },
            "grounding_link_profiles": {
                "manifest_b_h2d_jitter": {
                    "profile_family": "link",
                    "model_kind": "bounded_fractional_with_exponential_tail",
                    "jitter_fraction": 0.25,
                    "tail_probability": 0.0,
                },
                "manifest_b_d2h_tail": {
                    "profile_family": "link",
                    "model_kind": "bounded_fractional_with_exponential_tail",
                    "jitter_fraction": 0.02,
                    "tail_probability": 1.0,
                    "tail_multiplier": 1.5,
                    "tail_cap": 0.5,
                },
            },
            "grounding_machine_profile_by_stage": {"QEC_DECODE": "manifest_b_thermal"},
            "grounding_machine_profiles": {
                "manifest_b_thermal": {
                    "profile_family": "machine_regime",
                    "model_kind": "piecewise_slowdown_interval",
                    "regime_bucket_s": 1.0,
                    "slowdown_probability": 1.0,
                    "slowdown_strength": 0.35,
                    "additive_delay_s": 5e-7,
                }
            },
            "grounding_fault_profile_by_stage": {"QEC_CTRL_APPLY": "manifest_b_apply_fault"},
            "grounding_fault_profiles": {
                "manifest_b_apply_fault": {
                    "profile_family": "fault",
                    "model_kind": "deterministic_hazard",
                    "hazard_probability": 1.0,
                    "fault_delay_s": 2e-6,
                    "default_action": "retry",
                }
            },
        },
    ],
)
def test_grounded_qec_multiple_jitter_decay_fault_manifests_are_replay_stable_for_n4(
    manifest: dict[str, object],
) -> None:
    cfg = SimConfig(seed=202, grounding_enabled=True, **manifest)
    qec = _small_synthetic_qec(decode_device="GPU")

    first_sim, first_jobs = _run_qec_jobs(n=4, cfg=cfg, qec=qec)
    second_sim, second_jobs = _run_qec_jobs(n=4, cfg=cfg, qec=qec)

    assert _qec_trace_signature(second_sim) == _qec_trace_signature(first_sim)
    assert len(first_sim.job_end) == 4
    for job in first_jobs + second_jobs:
        assert job.meta["qec_rounds_done"] == 2
        assert job.meta["qec_pending"] == 0

    link_profile_ids = {
        entry["grounding"]["link"]["profile_id"]
        for entries in first_sim.job_task_log.values()
        for entry in entries
        if "grounding" in entry and "link" in entry["grounding"]
    }
    assert set(manifest["grounding_link_profile_by_stage"].values()) <= link_profile_ids

    traces = [
        entry["grounding"]
        for entries in first_sim.job_task_log.values()
        for entry in entries
        if "grounding" in entry
    ]
    assert any(trace.get("machine", {}).get("profile_id", "").startswith("manifest_") for trace in traces)
    assert any(trace.get("fault", {}).get("event_occurs") is True for trace in traces)
    assert all(trace.get("link", {}).get("dense_manifest_rows", 0) == 0 for trace in traces)


def test_grounding_qec_round_values_are_order_independent_for_reverse_order() -> None:
    ctx = GroundingContext.from_config(
        SimConfig(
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
