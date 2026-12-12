"""Subroutine and arrival configuration normalization."""

from __future__ import annotations

import math
from collections.abc import Iterable
from typing import Any

from hybridqc.modeling.workload import JobSpec
from hybridqc.subroutines.circuit_cutting import CircuitCuttingConfig
from hybridqc.subroutines.compilation import CompilationConfig
from hybridqc.subroutines.qec import (
    QECConfig,
    qec_calibrated_decode_estimate,
    qec_calibrated_model,
)
from hybridqc.subroutines.qem import QEMConfig
from hybridqc.subroutines.qem import exec_multiplier as qem_exec_multiplier

from ..schema import (
    NativeArrivalConfig,
    NativeArrivalReplayEntry,
    NativeCircuitCuttingConfig,
    NativeCompilationConfig,
    NativeQECConfig,
    NativeQEMConfig,
)


def normalize_compilation_config(cfg: CompilationConfig | None) -> NativeCompilationConfig:
    if cfg is None:
        return NativeCompilationConfig()
    return NativeCompilationConfig(
        enabled=bool(cfg.enabled),
        variant=str(cfg.variant),
        compile_device=str(cfg.compile_device),
        per_dqc=bool(cfg.per_dqc),
        cache_enabled=bool(cfg.cache_enabled),
        cache_hit_rate=float(cfg.cache_hit_rate),
        cache_hit_factor=float(cfg.cache_hit_factor),
        compile_error_budget=float(cfg.compile_error_budget),
        max_2q_gate_count=int(cfg.max_2q_gate_count),
        max_depth=int(cfg.max_depth),
        target_basis_size=int(cfg.target_basis_size),
        routing_heuristic=str(cfg.routing_heuristic),
        approximation_level=float(cfg.approximation_level),
        calibration_change_rate=float(cfg.calibration_change_rate),
        parameter_only_recompile=bool(cfg.parameter_only_recompile),
        topology_signature=str(cfg.topology_signature),
        calibration_signature=str(cfg.calibration_signature),
        structure_signature=str(cfg.structure_signature),
        output_depth_factor=float(cfg.output_depth_factor),
        output_2q_gate_factor=float(cfg.output_2q_gate_factor),
        accelerator_mode=str(cfg.accelerator_mode),
        compile_workers=int(cfg.compile_workers),
    )


def normalize_qem_config(cfg: QEMConfig | None) -> NativeQEMConfig:
    if cfg is None:
        return NativeQEMConfig()
    return NativeQEMConfig(
        enabled=bool(cfg.enabled),
        variant=str(cfg.variant),
        calibration_device=str(cfg.calibration_device),
        apply_device=str(cfg.apply_device),
        calibrate_once=bool(cfg.calibrate_once),
        execution_multiplier=float(qem_exec_multiplier(cfg)),
        sample_overhead=float(cfg.sample_overhead),
        variance_overhead=float(cfg.variance_overhead),
        bias_reduction=float(cfg.bias_reduction),
        target_confidence=float(cfg.target_confidence),
        noise_drift_rate=float(cfg.noise_drift_rate),
        calibration_refresh_s=float(cfg.calibration_refresh_s),
        stabilization_overhead_s=float(cfg.stabilization_overhead_s),
        calibration_failure_rate=float(cfg.calibration_failure_rate),
        dynamic_circuit=bool(cfg.dynamic_circuit),
        measurement_channel_factor=float(cfg.measurement_channel_factor),
        crosstalk_factor=float(cfg.crosstalk_factor),
        logical_qem=bool(cfg.logical_qem),
        logical_noise_scale=float(cfg.logical_noise_scale),
    )


def normalize_cutting_config(cfg: CircuitCuttingConfig | None) -> NativeCircuitCuttingConfig:
    if cfg is None:
        return NativeCircuitCuttingConfig()
    return NativeCircuitCuttingConfig(
        enabled=bool(cfg.enabled),
        variant=str(cfg.variant),
        optimizer_device=str(cfg.optimizer_device),
        reconstruction_device=str(cfg.reconstruction_device),
        precompute_once=bool(cfg.precompute_once),
        execution_model=str(cfg.execution_model),
        scheduling_mode=str(cfg.scheduling_mode),
        qpd_gamma=float(cfg.qpd_gamma),
        max_gamma=float(cfg.max_gamma),
        cut_search_timeout_s=float(cfg.cut_search_timeout_s),
        max_backjumps=int(cfg.max_backjumps),
        gate_lo=bool(cfg.gate_lo),
        wire_lo=bool(cfg.wire_lo),
        distributed_reconstruction=bool(cfg.distributed_reconstruction),
        reconstruction_workers=int(cfg.reconstruction_workers),
        fanin_tree_depth=int(cfg.fanin_tree_depth),
        shuffle_bandwidth_Bps=float(cfg.shuffle_bandwidth_Bps),
        fragment_heterogeneity=float(cfg.fragment_heterogeneity),
        hardware_max_qubits=int(cfg.hardware_max_qubits),
        hardware_max_depth=int(cfg.hardware_max_depth),
        fidelity_budget=float(cfg.fidelity_budget),
        qaoa_sampling_mode=bool(cfg.qaoa_sampling_mode),
        shot_allocation_strategy=str(cfg.shot_allocation_strategy),
    )


def normalize_qec_config(cfg: QECConfig | None) -> NativeQECConfig:
    if cfg is None:
        return NativeQECConfig()
    calibration = qec_calibrated_model(cfg)
    calibration_meta: dict[str, Any] = {}
    if calibration is not None:
        calibration_job = JobSpec(job_id=-1, dqc_logical_qubits=max(1, int(cfg.code_distance)))
        estimate = qec_calibrated_decode_estimate(calibration_job, cfg, track_state=True)
        if estimate is not None:
            calibration_meta = dict(calibration_job.meta)
    return NativeQECConfig(
        enabled=bool(cfg.enabled),
        model=str(cfg.model),
        mode=str(cfg.mode),
        rounds=int(cfg.rounds),
        cycle_s=float(cfg.cycle_s),
        interval_scope=str(getattr(cfg, "interval_scope", "stage")),
        interval_batch_executions=int(getattr(cfg, "interval_batch_executions", 1)),
        ctrl_readout_s=float(cfg.ctrl_readout_s),
        decode_s=float(cfg.decode_s),
        ctrl_apply_s=float(cfg.ctrl_apply_s),
        syndrome_bytes=int(cfg.syndrome_bytes),
        feedback_bytes=int(cfg.feedback_bytes),
        backlog_limit=int(cfg.backlog_limit),
        decode_batch_syndromes=int(cfg.decode_batch_syndromes),
        decode_scale=float(cfg.decode_scale),
        transfer_scale=float(cfg.transfer_scale),
        controller_scale=float(cfg.controller_scale),
        neural_model_load_s=float(cfg.neural_model_load_s),
        decode_reference_syndromes=int(cfg.decode_reference_syndromes),
        decode_reference_distance=int(cfg.decode_reference_distance),
        bp_iterations=int(cfg.bp_iterations),
        neural_model_params_m=float(cfg.neural_model_params_m),
        fluid_reference_active_dqc=int(cfg.fluid_reference_active_dqc),
        fluid_max_rho=float(cfg.fluid_max_rho),
        decoder=str(cfg.decoder),
        decode_device=str(cfg.decode_device),
        compute_mode=str(cfg.compute_mode),
        machine_provider=str(calibration_meta.get("qec_machine_provider", cfg.machine_provider)),
        allocation_profile=str(
            calibration_meta.get("qec_allocation_profile", cfg.allocation_profile)
        ),
        decoder_provider=str(calibration_meta.get("qec_decoder_provider", cfg.decoder_provider)),
        decoder_backend=str(calibration_meta.get("qec_decoder_backend", cfg.decoder_backend)),
        calibration_version=str(
            calibration_meta.get(
                "qec_calibration_version",
                calibration.calibration_version
                if calibration is not None
                else cfg.calibration_version,
            )
        ),
        physical_error=float(cfg.physical_error),
        calibrated_decode_intercept_s=float(calibration.intercept_s)
        if calibration is not None
        else 0.0,
        calibrated_decode_distance_exp=float(calibration.distance_exp)
        if calibration is not None
        else 0.0,
        calibrated_decode_rounds_exp=float(calibration.rounds_exp)
        if calibration is not None
        else 0.0,
        calibrated_decode_batch_exp=float(calibration.batch_exp)
        if calibration is not None
        else 0.0,
        calibrated_decode_physical_error_exp=float(calibration.physical_error_exp)
        if calibration is not None
        else 0.0,
        calibrated_decode_unit_kind=str(calibration.unit_kind) if calibration is not None else "",
        calibrated_decode_source=str(calibration.source) if calibration is not None else "",
        calibrated_add_neural_model_load=bool(calibration.add_neural_model_load)
        if calibration is not None
        else False,
        code_family=str(cfg.code_family),
        code_distance=int(cfg.code_distance),
        syndrome_bits_per_check=float(cfg.syndrome_bits_per_check),
        feedback_bits_per_data_qubit=float(cfg.feedback_bits_per_data_qubit),
        code_rate=float(cfg.code_rate),
        code_instances=int(cfg.code_instances),
        code_data_qubits=int(cfg.code_data_qubits),
        code_checks=int(cfg.code_checks),
        hgp_n1=int(cfg.hgp_n1),
        hgp_k1=int(cfg.hgp_k1),
        hgp_n2=int(cfg.hgp_n2),
        hgp_k2=int(cfg.hgp_k2),
        window_rounds=int(cfg.window_rounds),
        overlap_rounds=int(cfg.overlap_rounds),
        commit_delay_rounds=int(cfg.commit_delay_rounds),
        parallel_windows=int(cfg.parallel_windows),
        stream_latency_s=float(cfg.stream_latency_s),
        feedforward_delay_s=float(cfg.feedforward_delay_s),
        decoder_timeout_s=float(cfg.decoder_timeout_s),
        logical_error_per_round=float(cfg.logical_error_per_round),
        speculation_accuracy=float(cfg.speculation_accuracy),
        misprediction_penalty_s=float(cfg.misprediction_penalty_s),
        bp_osd_order=int(cfg.bp_osd_order),
        check_weight=int(cfg.check_weight),
        variable_degree=int(cfg.variable_degree),
        syndrome_circuit_depth=int(cfg.syndrome_circuit_depth),
        ancilla_qubits=int(cfg.ancilla_qubits),
        loss_detection_rate=float(cfg.loss_detection_rate),
        erasure_conversion_gain=float(cfg.erasure_conversion_gain),
    )


def normalize_arrival_config(cfg: Any | None, sim_cfg: Any) -> NativeArrivalConfig:
    if cfg is None:
        return NativeArrivalConfig(horizon_s=float(getattr(sim_cfg, "horizon_s", 0.0)))
    if isinstance(cfg, NativeArrivalConfig):
        return cfg
    seed_authority = getattr(cfg, "seed_authority", None)
    replay_entries = []
    for entry in getattr(cfg, "legacy_replay", ()) or ():
        if isinstance(entry, NativeArrivalReplayEntry):
            replay_entries.append(entry)
        elif isinstance(entry, dict):
            replay_entries.append(
                NativeArrivalReplayEntry(
                    job_id=int(entry["job_id"]),
                    arrival_tick=str(entry["arrival_tick"]),
                )
            )
        else:
            replay_entries.append(
                NativeArrivalReplayEntry(
                    job_id=int(entry.job_id),
                    arrival_tick=str(entry.arrival_tick),
                )
            )
    return NativeArrivalConfig(
        mode=str(getattr(cfg, "mode", "static")),
        horizon_s=float(getattr(cfg, "horizon_s", getattr(sim_cfg, "horizon_s", 0.0))),
        rate_per_s=float(getattr(cfg, "rate_per_s", 0.0)),
        mmpp_lambda0=float(getattr(cfg, "lambda0", 0.02)),
        mmpp_lambda1=float(getattr(cfg, "lambda1", 0.20)),
        mmpp_q01=float(getattr(cfg, "q01", 0.02)),
        mmpp_q10=float(getattr(cfg, "q10", 0.05)),
        seed_authority=None if seed_authority is None else int(seed_authority),
        stream=int(getattr(cfg, "stream", 0)),
        job_count_bound=int(getattr(cfg, "job_count_bound", 0)),
        legacy_replay=tuple(replay_entries),
    )


def _arrival_tick_from_seconds(value: float, field: str) -> int:
    seconds = float(value)
    if not math.isfinite(seconds) or seconds < 0.0:
        raise ValueError(f"{field} must be finite and nonnegative")
    scaled = seconds * 1_000_000_000_000.0
    if not math.isfinite(scaled) or scaled >= float((1 << 127) - 1):
        raise ValueError(f"{field} tick overflow")
    floor = math.floor(scaled)
    return floor + (1 if scaled - floor >= 0.5 else 0)


def build_legacy_arrival_replay_config(
    jobs: Iterable[JobSpec],
    *,
    arrival_times_s: Iterable[float],
    horizon_s: float,
) -> NativeArrivalConfig:
    job_list = list(jobs)
    job_ids = [int(job.job_id) for job in job_list]
    if len(set(job_ids)) != len(job_ids):
        raise ValueError("legacy arrival replay contains a duplicate job id")

    horizon = float(horizon_s)
    if not math.isfinite(horizon) or horizon <= 0.0:
        raise ValueError("legacy arrival replay horizon must be finite and positive")
    horizon_tick = _arrival_tick_from_seconds(horizon, "legacy arrival replay horizon")
    if horizon_tick == 0:
        raise ValueError("legacy arrival replay horizon must span at least one tick")
    times = sorted(float(value) for value in arrival_times_s)
    if len(times) < len(job_ids):
        raise ValueError(
            f"legacy arrival replay needs at least {len(job_ids)} arrival times; got {len(times)}"
        )
    selected = times[: len(job_ids)]
    ticks = [_arrival_tick_from_seconds(value, "legacy arrival replay time") for value in selected]
    if any(arrival_tick >= horizon_tick for arrival_tick in ticks):
        raise ValueError("legacy arrival replay times must be inside the strict horizon")
    replay = tuple(
        NativeArrivalReplayEntry(job_id=job_id, arrival_tick=str(arrival_tick))
        for job_id, arrival_tick in zip(sorted(job_ids), ticks, strict=True)
    )
    return NativeArrivalConfig(
        mode="legacy_replay_v1",
        horizon_s=horizon,
        job_count_bound=len(job_ids),
        legacy_replay=replay,
    )
