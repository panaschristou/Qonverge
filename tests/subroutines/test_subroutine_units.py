from __future__ import annotations

import math
import random

import pytest

import hybridqc.subroutines.quality as quality_subroutine
from hybridqc.workloads.spec import JobSpec
from hybridqc.subroutines.circuit_cutting import (
    CircuitCuttingConfig,
    ensure_cutting_state,
    payload_bytes as cutting_payload_bytes,
    scheduler_fragments,
)
from hybridqc.subroutines.compilation import (
    CompilationConfig,
    complete_compilation,
    ensure_compilation_state,
    needs_compilation,
    note_send_dqc,
    payload_bytes as compilation_payload_bytes,
    stage_time_s as compilation_stage_time_s,
    start_compilation,
)
from hybridqc.subroutines.qec import (
    QECConfig,
    decoder_profile,
    ensure_qec_state,
    handle_after_apply,
    handle_after_dqc,
    normalize_decoder,
    qec_allocation_profile,
    qec_calibrated_model,
    qec_stage_queue_completion_s,
    qec_stage_queue_effective_duration_s,
    qec_stage_queue_heavy_shared_tail_s,
    qec_stage_queue_light_single_shared_tail_s,
    qec_stage_queue_light_shared_resource_slack,
    qec_stage_queue_stage_capacities,
    qec_stage_queue_retention_s,
    qec_uses_shared_resource_slack_fluid,
    qec_decode_time_s,
    qec_code_stats,
    qec_feedback_bytes,
    qec_syndrome_bytes,
    validate_qec_config,
)
from hybridqc.subroutines.qem import (
    QEMConfig,
    exec_multiplier,
    mark_applied,
    mark_calibrated,
    mitigation_metrics,
    needs_calibration,
    payload_bytes as qem_payload_bytes,
)
from hybridqc.subroutines.quality import (
    TimeToTargetQualityModel,
    ensure_job_quality_metadata,
)


def test_compilation_cache_state_controls_stage_times_and_payloads() -> None:
    job = JobSpec(job_id=1, dqc_depth=1200, dqc_logical_qubits=32, dqc_num_circuits=8, param_count=16)
    cfg = CompilationConfig(enabled=True, cache_enabled=True, cache_hit_rate=1.0, cache_hit_factor=0.25)

    note_send_dqc(job, cfg)
    assert needs_compilation(job, cfg)
    start_compilation(job, cfg, randu=0.0)
    assert job.meta["compilation_cache_hit"] is True
    uncached_job = JobSpec(job_id=10, dqc_depth=1200, dqc_logical_qubits=32, dqc_num_circuits=8, param_count=16)
    uncached = CompilationConfig(enabled=True, cache_enabled=False)
    cached_time = compilation_stage_time_s(job, cfg, "COMPILATION_ANALYZE")
    uncached_time = compilation_stage_time_s(uncached_job, uncached, "COMPILATION_ANALYZE")
    assert cached_time == pytest.approx(0.25 * uncached_time)
    assert compilation_payload_bytes(job, cfg, "COMPILATION_IR_TX") > 72_000

    complete_compilation(job, cfg)
    assert job.meta["compilation_runs"] == 1
    assert job.meta["compilation_cache_hits"] == 1
    assert not needs_compilation(job, cfg)


def test_circuit_cutting_derives_fragment_metadata_and_payloads() -> None:
    job = JobSpec(job_id=2, dqc_depth=1500, dqc_logical_qubits=96, dqc_num_circuits=12, dqc_shots=128)
    cfg = CircuitCuttingConfig(
        enabled=True,
        variant="dynamic_cut_selection",
        max_subcircuit_qubits=32,
        max_subcircuit_depth=500,
        scheduling_mode="fragmented",
        num_samples=512,
    )

    ensure_cutting_state(job, cfg)

    assert job.meta["cutting_cuts"] > 0
    assert job.meta["cutting_fragment_count"] > 1
    assert job.meta["cutting_exec_multiplier"] > 1.0
    assert cutting_payload_bytes(job, cfg, "CUT_METADATA_TX") > 36_000
    assert cutting_payload_bytes(job, cfg, "CUT_RESULT_TX") > 72_000
    fragments = scheduler_fragments(job, cfg)
    assert fragments == min(job.meta["cutting_fragment_count"], cfg.max_scheduler_fragments)
    assert job.meta["cutting_fragment_qubits"] <= cfg.max_subcircuit_qubits


def test_qem_tracks_calibration_apply_state_and_multiplier() -> None:
    job = JobSpec(job_id=3, dqc_logical_qubits=64, dqc_num_circuits=32, dqc_shots=256, param_count=10)
    cfg = QEMConfig(enabled=True, variant="pec", pec_gamma=3.0, execution_scale_cap=8.0)

    assert needs_calibration(job, cfg)
    mark_calibrated(job, cfg)
    assert not needs_calibration(job, cfg)
    mark_applied(job, cfg)

    assert job.meta["qem_calibration_runs"] == 1
    assert job.meta["qem_apply_runs"] == 1
    assert exec_multiplier(cfg) == pytest.approx(8.0)
    assert qem_payload_bytes(job, cfg, "QEM_CALIB_TX") > 20_000
    assert qem_payload_bytes(job, cfg, "QEM_APPLY") > 26_000


def test_qem_modern_knobs_track_sampling_variance_and_logical_overheads() -> None:
    job = JobSpec(job_id=33, dqc_logical_qubits=12, dqc_num_circuits=18, dqc_shots=1024)
    cfg = QEMConfig(
        enabled=True,
        variant="zne",
        zne_scale_factors=(1.0, 1.5, 2.0, 3.0),
        sample_overhead=1.4,
        variance_overhead=2.5,
        bias_reduction=0.72,
        target_confidence=0.99,
        noise_drift_rate=0.03,
        calibration_refresh_s=0.004,
        stabilization_overhead_s=0.002,
        dynamic_circuit=True,
        measurement_channel_factor=1.8,
        crosstalk_factor=1.3,
        logical_qem=True,
        logical_noise_scale=0.35,
    )

    mark_calibrated(job, cfg)
    mark_applied(job, cfg)
    metrics = mitigation_metrics(job, cfg)

    assert exec_multiplier(cfg) > 1.0
    assert metrics["sample_overhead"] == pytest.approx(1.4)
    assert metrics["variance_overhead"] == pytest.approx(2.5)
    assert metrics["effective_noise_scale"] == pytest.approx(0.35 * 1.03)
    assert metrics["bias_reduction"] == pytest.approx(0.72)
    assert job.meta["qem_dynamic_circuit"] is True
    assert job.meta["qem_logical_qem"] is True
    assert qem_payload_bytes(job, cfg, "QEM_APPLY") > qem_payload_bytes(job, QEMConfig(enabled=True, variant="zne"), "QEM_APPLY")


def test_circuit_cutting_state_of_art_knobs_bound_overhead_and_reconstruction() -> None:
    job = JobSpec(job_id=22, dqc_depth=2400, dqc_logical_qubits=144, dqc_num_circuits=8, dqc_shots=256)
    cfg = CircuitCuttingConfig(
        enabled=True,
        variant="dynamic_cut_selection",
        max_subcircuit_qubits=48,
        max_subcircuit_depth=600,
        execution_model="exact_qpd",
        qpd_gamma=7.0,
        max_gamma=5.0,
        cut_search_timeout_s=0.25,
        max_backjumps=32,
        gate_lo=True,
        wire_lo=True,
        distributed_reconstruction=True,
        reconstruction_workers=8,
        fanin_tree_depth=3,
        shuffle_bandwidth_Bps=5e9,
        fragment_heterogeneity=0.4,
        hardware_max_qubits=64,
        hardware_max_depth=800,
        fidelity_budget=0.02,
        qaoa_sampling_mode=True,
        shot_allocation_strategy="variance",
    )

    ensure_cutting_state(job, cfg)

    assert job.meta["cutting_qpd_gamma"] == pytest.approx(5.0)
    assert job.meta["cutting_gamma_squared"] == pytest.approx(25.0)
    assert job.meta["cutting_exec_multiplier"] == pytest.approx(25.0)
    assert job.meta["cutting_reconstruction_workers"] == 8
    assert job.meta["cutting_distributed_reconstruction"] is True
    assert job.meta["cutting_hardware_cap_active"] is True
    assert job.meta["cutting_shot_allocation_strategy"] == "variance"
    assert scheduler_fragments(job, cfg) >= 8


def test_compilation_state_of_art_knobs_track_budgeted_outputs_and_speedups() -> None:
    job = JobSpec(
        job_id=11,
        dqc_depth=1800,
        dqc_logical_qubits=80,
        dqc_num_circuits=4,
        gate_count_1q=9_000,
        gate_count_2q=3_000,
    )
    cfg = CompilationConfig(
        enabled=True,
        variant="controlled_error",
        routing_heuristic="noise_adaptive_sabre",
        compile_error_budget=0.015,
        max_depth=950,
        max_2q_gate_count=2_200,
        target_basis_size=5,
        approximation_level=0.2,
        calibration_change_rate=0.08,
        parameter_only_recompile=True,
        topology_signature="heavy_hex_156",
        calibration_signature="cal-2026-05",
        structure_signature="ansatz-a",
        output_depth_factor=0.72,
        output_2q_gate_factor=0.66,
        accelerator_mode="gpu",
        compile_workers=4,
    )

    ensure_compilation_state(job, cfg)
    route_s = compilation_stage_time_s(job, cfg, "COMPILATION_ROUTE")

    assert job.meta["compilation_routing_heuristic"] == "noise_adaptive_sabre"
    assert job.meta["compilation_output_depth"] == 950
    assert job.meta["compilation_output_2q_gates"] == 1980
    assert job.meta["compilation_error_budget"] == pytest.approx(0.015)
    assert job.meta["compilation_cache_scope"] == "structure+topology+calibration"
    assert route_s > 0.0
    assert route_s < compilation_stage_time_s(job, CompilationConfig(enabled=True, variant="controlled_error"), "COMPILATION_ROUTE")
    assert compilation_payload_bytes(job, cfg, "COMPILATION_IR_TX") > 0


def test_qec_surface_code_state_and_payloads_are_deterministic() -> None:
    job = JobSpec(job_id=4, dqc_logical_qubits=2)
    cfg = QECConfig(enabled=True, rounds=2, code_family="surface", code_distance=3, mode="blocking")

    stats = qec_code_stats(job, cfg)
    assert stats.family == "surface_rotated"
    assert stats.data_qubits == 18
    assert stats.checks == 16
    assert qec_syndrome_bytes(job, cfg) == 2
    assert qec_feedback_bytes(job, cfg) == 3

    ensure_qec_state(job, total_exec_s=0.2, cfg=cfg)
    assert job.meta["qec_total_rounds"] == 2
    assert job.meta["qec_round_exec_s"] == pytest.approx(0.1)
    assert handle_after_dqc(job, cfg) == ["QEC_READOUT"]
    enqueue, complete = handle_after_apply(job, cfg)
    assert enqueue == ["DQC"]
    assert complete is False


def test_qec_interval_scope_pub_uses_single_pub_interval() -> None:
    job = JobSpec(
        job_id=45,
        dqc_num_circuits=50,
        dqc_shots=198,
        dqc_circuit_len_us=90.2,
        dqc_logical_qubits=4,
    )
    cfg = QECConfig(
        enabled=True,
        rounds=0,
        cycle_s=1.1e-6,
        interval_scope="pub",
    )

    ensure_qec_state(job, total_exec_s=50 * 198 * 90.2e-6, cfg=cfg)

    assert job.meta["qec_interval_scope"] == "pub"
    assert job.meta["qec_total_rounds"] == 82
    assert job.meta["qec_round_exec_s"] == pytest.approx(90.2e-6 / 82)


def test_qec_interval_rounds_cover_non_divisible_interval() -> None:
    job = JobSpec(job_id=46, dqc_circuit_len_us=10.1, dqc_logical_qubits=4)
    cfg = QECConfig(
        enabled=True,
        rounds=0,
        cycle_s=1.0e-6,
        interval_scope="pub",
    )

    ensure_qec_state(job, total_exec_s=10.1e-6, cfg=cfg)

    assert job.meta["qec_total_rounds"] == 11
    assert job.meta["qec_round_exec_s"] == pytest.approx(10.1e-6 / 11)


def test_qec_interval_scope_legacy_aliases_are_canonicalized() -> None:
    circuit_job = JobSpec(job_id=47, dqc_circuit_len_us=10.0, dqc_logical_qubits=4)
    circuit_cfg = QECConfig(enabled=True, rounds=1, interval_scope="circuit")
    ensure_qec_state(circuit_job, total_exec_s=0.1, cfg=circuit_cfg)

    batch_job = JobSpec(job_id=48, dqc_circuit_len_us=10.0, dqc_logical_qubits=4)
    batch_cfg = QECConfig(enabled=True, rounds=1, interval_scope="batch")
    ensure_qec_state(batch_job, total_exec_s=0.1, cfg=batch_cfg)

    assert circuit_job.meta["qec_interval_scope"] == "pub"
    assert batch_job.meta["qec_interval_scope"] == "pub_group"


def test_qec_full_stage_helper_excludes_experimental_windowed_models() -> None:
    from hybridqc.subroutines.qec import qec_uses_full_stage

    assert qec_uses_full_stage(QECConfig(enabled=True, model="full_stage"))
    assert not qec_uses_full_stage(QECConfig(enabled=True, model="windowed_qec"))
    assert not qec_uses_full_stage(QECConfig(enabled=True, model="predictive_windowed_qec"))


def test_qec_accepts_bp_osd_and_belief_find_decoder_profiles() -> None:
    for decoder in ("bp_osd", "belief_find"):
        cfg = QECConfig(enabled=True, decoder=decoder, code_family="toric_surface", code_distance=5)

        validate_qec_config(cfg)

        assert normalize_decoder(decoder) == decoder
        assert decoder_profile(decoder).default_decode_device == "CPU"

    job = JobSpec(job_id=46, dqc_logical_qubits=4)
    bp_cfg = QECConfig(
        enabled=True,
        decoder="bp_osd",
        code_family="qldpc_hgp",
        code_distance=7,
        bp_iterations=40,
        bp_osd_order=2,
        calibration_version="generic",
    )
    base_cfg = QECConfig(
        enabled=True,
        decoder="bp_osd",
        code_family="qldpc_hgp",
        code_distance=7,
        bp_iterations=20,
        bp_osd_order=0,
        calibration_version="generic",
    )

    assert qec_decode_time_s(job, bp_cfg, base_decode_s=10e-6) > qec_decode_time_s(
        JobSpec(job_id=47, dqc_logical_qubits=4),
        base_cfg,
        base_decode_s=10e-6,
    )


def test_qec_generic_runtime_can_be_forced_for_theoretical_fallback() -> None:
    job = JobSpec(job_id=52, dqc_logical_qubits=1)
    cfg = QECConfig(
        enabled=True,
        decoder="mwpm",
        code_family="surface_rotated",
        code_distance=7,
        rounds=14,
        decode_batch_syndromes=128,
        calibration_version="generic",
    )

    decode_s = qec_decode_time_s(job, cfg, base_decode_s=10e-6)

    assert decode_s == pytest.approx(2.2733166849341514e-7)
    assert "qec_calibration_source" not in job.meta


def test_qec_stage_queue_completion_overlaps_round_arrivals_with_stage_drain() -> None:
    completion = qec_stage_queue_completion_s(
        rounds=3,
        cycle_s=1.0,
        readout_s=0.1,
        syndrome_tx_s=0.2,
        decode_s=2.0,
        feedback_tx_s=0.2,
        apply_s=0.1,
    )

    assert completion == pytest.approx(7.6)


def test_qec_stage_queue_completion_can_couple_decode_endpoint_lane() -> None:
    uncoupled = qec_stage_queue_completion_s(
        rounds=3,
        cycle_s=1.0,
        readout_s=0.1,
        syndrome_tx_s=0.4,
        decode_s=2.0,
        feedback_tx_s=0.6,
        apply_s=0.1,
    )
    coupled = qec_stage_queue_completion_s(
        rounds=3,
        cycle_s=1.0,
        readout_s=0.1,
        syndrome_tx_s=0.4,
        decode_s=2.0,
        feedback_tx_s=0.6,
        apply_s=0.1,
        couple_decode_endpoint=True,
    )
    half_coupled = qec_stage_queue_completion_s(
        rounds=3,
        cycle_s=1.0,
        readout_s=0.1,
        syndrome_tx_s=0.4,
        decode_s=2.0,
        feedback_tx_s=0.6,
        apply_s=0.1,
        couple_decode_endpoint=True,
        decode_endpoint_coupling=0.5,
    )

    assert uncoupled == pytest.approx(8.2)
    assert coupled == pytest.approx(10.2)
    assert half_coupled == pytest.approx(9.2)


def test_qec_stage_queue_effective_duration_blends_light_and_heavy_regimes() -> None:
    light = qec_stage_queue_effective_duration_s(
        nominal_s=8.0,
        protected_s=4.5,
        completion_s=6.5,
        rounds=100.0,
        ctrl_s=0.02,
        decode_s=0.02,
        syndrome_link_s=0.02,
        feedback_link_s=0.005,
    )
    light_guard = 8.0 + (6.5 - 4.5)
    assert 6.5 <= light < light_guard

    heavy = qec_stage_queue_effective_duration_s(
        nominal_s=8.0,
        protected_s=4.5,
        completion_s=60.0,
        rounds=100.0,
        ctrl_s=0.02,
        decode_s=1.0,
        syndrome_link_s=0.02,
        feedback_link_s=0.005,
    )
    assert heavy == pytest.approx(8.0 + (60.0 - 4.5))


def test_qec_stage_queue_effective_duration_adds_bounded_downstream_backpressure() -> None:
    baseline = qec_stage_queue_effective_duration_s(
        nominal_s=8.0,
        protected_s=4.5,
        completion_s=20.0,
        rounds=100.0,
        ctrl_s=0.02,
        decode_s=0.2,
        syndrome_link_s=0.02,
        feedback_link_s=0.005,
    )
    corrected = qec_stage_queue_effective_duration_s(
        nominal_s=8.0,
        protected_s=4.5,
        completion_s=20.0,
        rounds=100.0,
        ctrl_s=0.02,
        decode_s=0.2,
        syndrome_link_s=0.02,
        feedback_link_s=0.005,
        downstream_backpressure_s=4.0,
        downstream_backpressure_weight=0.5,
    )

    assert corrected == pytest.approx(baseline + 2.0)


def test_qec_stage_queue_retention_accounts_for_light_qec_concurrency() -> None:
    no_overlap = qec_stage_queue_retention_s(
        rounds=200.0,
        qec_service_s=10.0,
        protected_s=40.0,
        completion_s=40.0,
        active_dqc=1,
        dqc_queue_pressure=4.0,
        dqc_queue_density=4.0,
        dqc_population_pressure=4.0,
    )
    assert no_overlap == pytest.approx(0.0)

    no_backlog = qec_stage_queue_retention_s(
        rounds=200.0,
        qec_service_s=10.0,
        protected_s=40.0,
        completion_s=40.0,
        active_dqc=4,
        dqc_queue_pressure=1.0,
        dqc_queue_density=4.0,
        dqc_population_pressure=4.0,
    )
    assert no_backlog == pytest.approx(0.0)

    sparse_backlog = qec_stage_queue_retention_s(
        rounds=200.0,
        qec_service_s=10.0,
        protected_s=40.0,
        completion_s=40.0,
        active_dqc=4,
        dqc_queue_pressure=4.0,
        dqc_queue_density=0.9,
        dqc_population_pressure=4.0,
    )
    assert sparse_backlog == pytest.approx(0.0)

    finite_population = qec_stage_queue_retention_s(
        rounds=200.0,
        qec_service_s=10.0,
        protected_s=40.0,
        completion_s=40.0,
        active_dqc=4,
        dqc_queue_pressure=4.0,
        dqc_queue_density=4.0,
        dqc_population_pressure=1.0,
    )
    assert finite_population == pytest.approx(0.0)

    n2_overlap = qec_stage_queue_retention_s(
        rounds=200.0,
        qec_service_s=10.0,
        protected_s=40.0,
        completion_s=40.0,
        active_dqc=2,
        dqc_queue_pressure=2.0,
        dqc_queue_density=1.8,
        dqc_population_pressure=2.0,
    )
    n4_overlap = qec_stage_queue_retention_s(
        rounds=200.0,
        qec_service_s=10.0,
        protected_s=40.0,
        completion_s=40.0,
        active_dqc=4,
        dqc_queue_pressure=4.0,
        dqc_queue_density=2.5,
        dqc_population_pressure=4.0,
    )

    assert 0.0 < n2_overlap < n4_overlap
    assert n4_overlap < 10.0


def test_qec_stage_queue_retention_population_log_variant_scales_with_replication() -> None:
    common = dict(
        rounds=200.0,
        qec_service_s=10.0,
        protected_s=40.0,
        completion_s=40.0,
        active_dqc=4,
        dqc_queue_pressure=2.0,
        dqc_queue_density=1.6,
    )
    saturated_n2 = qec_stage_queue_retention_s(
        **common,
        dqc_population_pressure=2.0,
    )
    saturated_n4 = qec_stage_queue_retention_s(
        **common,
        dqc_population_pressure=4.0,
    )
    log_n2 = qec_stage_queue_retention_s(
        **common,
        dqc_population_pressure=2.0,
        retention_variant="population_log",
    )
    log_n4 = qec_stage_queue_retention_s(
        **common,
        dqc_population_pressure=4.0,
        retention_variant="population_log",
    )

    assert saturated_n2 == pytest.approx(saturated_n4)
    assert log_n2 == pytest.approx(saturated_n2)
    assert log_n4 > saturated_n4
    assert log_n4 <= 10.0


def test_qec_stage_queue_retention_tail_variant_boosts_dense_queue_pressure() -> None:
    common = dict(
        rounds=200.0,
        qec_service_s=10.0,
        protected_s=40.0,
        completion_s=40.0,
        active_dqc=4,
        dqc_queue_density=1.6,
        dqc_population_pressure=4.0,
    )
    base = qec_stage_queue_retention_s(
        **common,
        dqc_queue_pressure=2.0,
    )
    tail = qec_stage_queue_retention_s(
        **common,
        dqc_queue_pressure=4.0,
        retention_variant="tail_boost",
    )

    assert tail > base
    assert tail <= 10.0


def test_qec_stage_queue_retention_lightcap_boosts_light_not_heavy_qec() -> None:
    common = dict(
        rounds=200.0,
        qec_service_s=10.0,
        completion_s=40.0,
        active_dqc=4,
        dqc_queue_pressure=4.0,
        dqc_queue_density=2.5,
        dqc_population_pressure=4.0,
    )
    light_base = qec_stage_queue_retention_s(
        **common,
        protected_s=40.0,
    )
    light_cap = qec_stage_queue_retention_s(
        **common,
        protected_s=40.0,
        retention_variant="light_load_cap",
    )
    heavy_base = qec_stage_queue_retention_s(
        **common,
        protected_s=1.0,
    )
    heavy_cap = qec_stage_queue_retention_s(
        **common,
        protected_s=1.0,
        retention_variant="light_load_cap",
    )

    assert light_cap > light_base
    assert heavy_cap == pytest.approx(heavy_base, rel=0.03)


def test_qec_shared_resource_slack_mode_uses_host_parallelism() -> None:
    cfg = QECConfig(enabled=True, model="fluid_shared_resource_slack")
    assert qec_uses_shared_resource_slack_fluid(cfg)

    shared = qec_stage_queue_stage_capacities(
        decode_resource_base="CPU",
        ctrl_capacity=1.0,
        decode_capacity=32.0,
        shared_resource_slack=True,
    )
    single_lane = qec_stage_queue_stage_capacities(
        decode_resource_base="CPU",
        ctrl_capacity=1.0,
        decode_capacity=32.0,
        shared_resource_slack=False,
    )

    assert shared["decode_capacity"] == pytest.approx(32.0)
    assert shared["syndrome_link_capacity"] == pytest.approx(32.0)
    assert shared["feedback_link_capacity"] == pytest.approx(32.0)
    assert shared["decode_endpoint_coupling"] == pytest.approx(0.0)
    assert single_lane["syndrome_link_capacity"] == pytest.approx(1.0)
    assert single_lane["feedback_link_capacity"] == pytest.approx(1.0)


def test_qec_auto_stage_queue_slack_only_applies_to_light_shared_decode() -> None:
    assert qec_stage_queue_light_shared_resource_slack(
        decode_resource_base="CPU",
        decode_s=0.9e-6,
        syndrome_link_s=3.8e-6,
        feedback_link_s=3.8e-6,
    )
    assert not qec_stage_queue_light_shared_resource_slack(
        decode_resource_base="CPU",
        decode_s=15.0e-6,
        syndrome_link_s=3.8e-6,
        feedback_link_s=3.8e-6,
    )
    assert not qec_stage_queue_light_shared_resource_slack(
        decode_resource_base="QEC_DEDICATED",
        decode_s=0.9e-6,
        syndrome_link_s=3.8e-6,
        feedback_link_s=3.8e-6,
    )

    auto_light = qec_stage_queue_stage_capacities(
        decode_resource_base="CPU",
        ctrl_capacity=1.0,
        decode_capacity=32.0,
        auto_shared_resource_slack=True,
        decode_s=0.9e-6,
        syndrome_link_s=3.8e-6,
        feedback_link_s=3.8e-6,
    )
    auto_heavy = qec_stage_queue_stage_capacities(
        decode_resource_base="CPU",
        ctrl_capacity=1.0,
        decode_capacity=32.0,
        auto_shared_resource_slack=True,
        decode_s=15.0e-6,
        syndrome_link_s=3.8e-6,
        feedback_link_s=3.8e-6,
    )

    assert auto_light["syndrome_link_capacity"] == pytest.approx(32.0)
    assert auto_light["decode_endpoint_coupling"] == pytest.approx(0.0)
    assert auto_heavy["syndrome_link_capacity"] == pytest.approx(1.0)
    assert auto_heavy["decode_endpoint_coupling"] > 0.0


def test_qec_auto_stage_queue_heavy_tail_only_applies_to_replicated_heavy_shared_decode() -> None:
    light_tail = qec_stage_queue_heavy_shared_tail_s(
        decode_resource_base="CPU",
        qec_service_s=100.0,
        decode_s=5.0,
        syndrome_link_s=30.0,
        feedback_link_s=30.0,
        dqc_population_pressure=2.0,
    )
    n1_tail = qec_stage_queue_heavy_shared_tail_s(
        decode_resource_base="CPU",
        qec_service_s=100.0,
        decode_s=80.0,
        syndrome_link_s=10.0,
        feedback_link_s=10.0,
        dqc_population_pressure=1.0,
    )
    dedicated_tail = qec_stage_queue_heavy_shared_tail_s(
        decode_resource_base="QEC_DEDICATED",
        qec_service_s=100.0,
        decode_s=80.0,
        syndrome_link_s=10.0,
        feedback_link_s=10.0,
        dqc_population_pressure=2.0,
    )
    cpu_tail = qec_stage_queue_heavy_shared_tail_s(
        decode_resource_base="CPU",
        qec_service_s=100.0,
        decode_s=80.0,
        syndrome_link_s=10.0,
        feedback_link_s=10.0,
        dqc_population_pressure=2.0,
    )
    gpu_tail = qec_stage_queue_heavy_shared_tail_s(
        decode_resource_base="GPU",
        qec_service_s=100.0,
        decode_s=80.0,
        syndrome_link_s=10.0,
        feedback_link_s=10.0,
        dqc_population_pressure=2.0,
    )

    assert light_tail == pytest.approx(0.0)
    assert n1_tail == pytest.approx(0.0)
    assert dedicated_tail == pytest.approx(0.0)
    assert 0.0 < cpu_tail < gpu_tail
    assert gpu_tail <= 40.0


def test_qec_auto_stage_queue_light_single_tail_only_applies_to_single_light_shared_decode() -> None:
    light_single = qec_stage_queue_light_single_shared_tail_s(
        decode_resource_base="CPU",
        decode_s=5.0,
        syndrome_link_s=15.0,
        feedback_link_s=15.0,
        dqc_population_pressure=1.0,
    )
    replicated = qec_stage_queue_light_single_shared_tail_s(
        decode_resource_base="CPU",
        decode_s=5.0,
        syndrome_link_s=15.0,
        feedback_link_s=15.0,
        dqc_population_pressure=2.0,
    )
    heavy_single = qec_stage_queue_light_single_shared_tail_s(
        decode_resource_base="CPU",
        decode_s=20.0,
        syndrome_link_s=15.0,
        feedback_link_s=15.0,
        dqc_population_pressure=1.0,
    )

    assert light_single == pytest.approx(3.0)
    assert replicated == pytest.approx(0.0)
    assert heavy_single == pytest.approx(0.0)


def test_qec_windowed_streaming_decoder_knobs_affect_runtime_and_state() -> None:
    job = JobSpec(job_id=44, dqc_logical_qubits=4, dqc_num_circuits=8, dqc_shots=64)
    cfg = QECConfig(
        enabled=True,
        model="windowed_qec",
        mode="pipelined",
        decoder="sparse_blossom_streaming",
        code_family="surface_rotated",
        code_distance=7,
        window_rounds=6,
        overlap_rounds=2,
        commit_delay_rounds=1,
        parallel_windows=3,
        stream_latency_s=4e-6,
        feedforward_delay_s=2e-6,
        logical_error_per_round=1e-5,
        decoder_timeout_s=50e-6,
    )

    validate_qec_config(cfg)
    ensure_qec_state(job, total_exec_s=0.0012, cfg=cfg)
    decode_s = qec_decode_time_s(job, cfg, base_decode_s=20e-6)

    assert decode_s > 0.0
    assert decode_s < qec_decode_time_s(
        JobSpec(job_id=45, dqc_logical_qubits=4, dqc_num_circuits=8, dqc_shots=64),
            QECConfig(
                enabled=True,
                model="full_stage",
                decoder="mwpm",
                code_family="surface_rotated",
                code_distance=7,
                calibration_version="generic",
            ),
            base_decode_s=20e-6,
        )
    assert job.meta["qec_model"] == "windowed_qec"
    assert job.meta["qec_window_rounds"] == 6
    assert job.meta["qec_overlap_rounds"] == 2
    assert job.meta["qec_commit_delay_rounds"] == 1
    assert job.meta["qec_parallel_windows"] == 3
    assert job.meta["qec_decode_latency_s"] >= 4e-6
    assert job.meta["qec_feedforward_delay_s"] == pytest.approx(2e-6)
    assert job.meta["qec_logical_error_per_round"] == pytest.approx(1e-5)


def test_quality_model_calibrates_probability_and_threshold_decision() -> None:
    job = JobSpec(job_id=5, qa_shots=20, dqc_logical_qubits=64, dqc_shots=1000, dqc_num_circuits=100)
    p1 = ensure_job_quality_metadata(job, reference_multiplier=2.0)
    model = TimeToTargetQualityModel(p1=0.01, threshold=0.90)

    assert job.meta["qa_baseline_shots"] == 20
    assert p1 == pytest.approx(job.meta["qa_success_p"])
    required = model.required_reads(job)
    assert required > job.qa_shots
    assert model.should_skip_dqc(job, required, random.Random(0))
    assert not model.should_skip_dqc(job, max(1, required // 4), random.Random(0))


def _quality_facts(**overrides: object):
    job = JobSpec(
        job_id=51,
        qa_shots=1,
        qa_logical_qubits=128,
        dqc_logical_qubits=overrides.pop("dqc_logical_qubits", 32),
        dqc_shots=500,
        dqc_num_circuits=64,
    )
    kwargs = {
        "qa_success_p": 0.5,
        "target_confidence": 0.75,
        "reference_threshold": 0.9,
        "reference_multiplier": 4.0,
        "max_relative_amplification": 16.0,
        "size_penalty_alpha": 0.0,
        "time_advantage_factor": 1.0,
        "max_dqc_logical_qubits": 64,
        "max_dqc_shots": 1_200,
        "max_dqc_circuits": 128,
        "qa_success_p_source": "job_metadata",
    }
    kwargs.update(overrides)
    return quality_subroutine.build_quality_load_shedding_facts(job, **kwargs)


def test_quality_load_shedding_clamps_probability_and_target_before_ceiling() -> None:
    low = _quality_facts(qa_success_p=-4.0, target_confidence=-2.0)
    high = _quality_facts(qa_success_p=4.0, target_confidence=2.0)

    assert low.qa_success_p_clamped == 1e-6
    assert low.target_confidence_clamped == 1e-6
    assert low.required_reads == 1
    assert high.qa_success_p_clamped == 0.5
    assert high.target_confidence_clamped == 1.0 - 1e-9
    assert high.required_reads == math.ceil(
        math.log(1.0 - (1.0 - 1e-9)) / math.log(1.0 - 0.5)
    )


def test_quality_load_shedding_penalty_uses_ceiling_not_ties_to_even() -> None:
    facts = _quality_facts(
        dqc_logical_qubits=64,
        size_penalty_alpha=5.0 / 9.0,
    )

    assert facts.required_reads == 2
    assert facts.size_penalty == pytest.approx(1.25)
    assert facts.required_reads * facts.size_penalty == pytest.approx(2.5)
    assert round(2.5) == 2
    assert facts.penalized_target_reads == 3


def test_quality_load_shedding_rejects_reads_at_i64_upper_exclusive_boundary() -> None:
    with pytest.raises(ValueError, match="i64"):
        _quality_facts(
            dqc_logical_qubits=64,
            size_penalty_alpha=(float(1 << 62) - 1.0) / 0.45,
        )


def test_quality_load_shedding_gates_are_strict_at_equality() -> None:
    equal = _quality_facts(max_relative_amplification=2.0)
    exceeded = _quality_facts(
        max_relative_amplification=1.99,
        max_dqc_logical_qubits=31,
        max_dqc_shots=499,
        max_dqc_circuits=63,
    )

    assert equal.relative_amplification == 2.0
    assert equal.relative_amplification_gate_exceeded is False
    assert equal.dqc_logical_qubits_gate_exceeded is False
    assert equal.dqc_shots_gate_exceeded is False
    assert equal.dqc_circuits_gate_exceeded is False
    assert equal.size_gate_exceeded is False
    assert exceeded.relative_amplification_gate_exceeded is True
    assert exceeded.dqc_logical_qubits_gate_exceeded is True
    assert exceeded.dqc_shots_gate_exceeded is True
    assert exceeded.dqc_circuits_gate_exceeded is True
    assert exceeded.size_gate_exceeded is True


def test_quality_load_shedding_rejects_coercive_nonfinite_and_wide_inputs() -> None:
    for field_name, value, error in [
        ("qa_success_p", "0.1", TypeError),
        ("target_confidence", True, TypeError),
        ("time_advantage_factor", float("nan"), ValueError),
        ("max_dqc_shots", False, TypeError),
        ("max_dqc_circuits", 1 << 63, ValueError),
    ]:
        with pytest.raises(error):
            _quality_facts(**{field_name: value})
