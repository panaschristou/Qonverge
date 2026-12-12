"""Normalized configuration and request types for native execution."""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from typing import Any, Dict, List, Optional, Tuple


@dataclass(frozen=True)
class NativeNodeSpec:
    id: str
    base: str
    num_devices: int
    memory_gb: float
    qubits: int

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class NativeEdgeSpec:
    src: str
    dst: str
    latency_s: float
    bandwidth_Bps: float

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class NativeGraphSpec:
    nodes: Tuple[NativeNodeSpec, ...]
    edges: Tuple[NativeEdgeSpec, ...]

    def to_dict(self) -> Dict[str, Any]:
        return {
            "nodes": [n.to_dict() for n in self.nodes],
            "edges": [e.to_dict() for e in self.edges],
        }


@dataclass(frozen=True)
class NativeSimConfig:
    horizon_s: float
    seed: int
    dqc_allocation_mode: str
    dqc_partition_count: int
    dqc_partition_qubits: int

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class NativePolicyConfig:
    name: str
    params: Dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> Dict[str, Any]:
        return {"name": self.name, "params": dict(self.params)}


@dataclass(frozen=True)
class NativeCompilationConfig:
    enabled: bool = False
    variant: str = "latency_optimized"
    compile_device: str = "CPU"
    per_dqc: bool = False
    cache_enabled: bool = True
    cache_hit_rate: float = 0.65
    cache_hit_factor: float = 0.35
    compile_error_budget: float = 0.0
    max_2q_gate_count: int = 0
    max_depth: int = 0
    target_basis_size: int = 0
    routing_heuristic: str = "sabre"
    approximation_level: float = 0.0
    calibration_change_rate: float = 0.0
    parameter_only_recompile: bool = False
    topology_signature: str = ""
    calibration_signature: str = ""
    structure_signature: str = ""
    output_depth_factor: float = 1.0
    output_2q_gate_factor: float = 1.0
    accelerator_mode: str = "none"
    compile_workers: int = 1

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class NativeQEMConfig:
    enabled: bool = False
    variant: str = "readout_mitigation"
    calibration_device: str = "CPU"
    apply_device: str = "GPU"
    calibrate_once: bool = True
    execution_multiplier: float = 1.0
    sample_overhead: float = 1.0
    variance_overhead: float = 1.0
    bias_reduction: float = 0.0
    target_confidence: float = 0.95
    noise_drift_rate: float = 0.0
    calibration_refresh_s: float = 0.0
    stabilization_overhead_s: float = 0.0
    calibration_failure_rate: float = 0.0
    dynamic_circuit: bool = False
    measurement_channel_factor: float = 1.0
    crosstalk_factor: float = 1.0
    logical_qem: bool = False
    logical_noise_scale: float = 1.0

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class NativeCircuitCuttingConfig:
    enabled: bool = False
    variant: str = "dynamic_cut_selection"
    optimizer_device: str = "CPU"
    reconstruction_device: str = "GPU"
    precompute_once: bool = True
    execution_model: str = "sampled_qpd"
    scheduling_mode: str = "multiplier_only"
    qpd_gamma: float = 0.0
    max_gamma: float = 0.0
    cut_search_timeout_s: float = 0.0
    max_backjumps: int = 0
    gate_lo: bool = False
    wire_lo: bool = False
    distributed_reconstruction: bool = False
    reconstruction_workers: int = 1
    fanin_tree_depth: int = 0
    shuffle_bandwidth_Bps: float = 0.0
    fragment_heterogeneity: float = 0.0
    hardware_max_qubits: int = 0
    hardware_max_depth: int = 0
    fidelity_budget: float = 0.0
    qaoa_sampling_mode: bool = False
    shot_allocation_strategy: str = "uniform"

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class NativeQECConfig:
    enabled: bool = False
    model: str = "full_stage"
    mode: str = "blocking"
    # auto is accepted as explicit for older configs.
    full_stage_executor: str = "explicit"
    rounds: int = 0
    cycle_s: float = 0.0
    # stage, pub, shot, pub_group. Legacy aliases: circuit -> pub, batch -> pub_group.
    interval_scope: str = "stage"
    interval_batch_executions: int = 1
    ctrl_readout_s: float = 0.0
    decode_s: float = 0.0
    ctrl_apply_s: float = 0.0
    syndrome_bytes: int = 0
    feedback_bytes: int = 0
    backlog_limit: int = 2
    decode_batch_syndromes: int = 1
    decode_scale: float = 1.0
    transfer_scale: float = 1.0
    controller_scale: float = 1.0
    neural_model_load_s: float = 0.0
    decode_reference_syndromes: int = 256
    decode_reference_distance: int = 5
    bp_iterations: int = 20
    neural_model_params_m: float = 5.0
    fluid_reference_active_dqc: int = 1
    fluid_max_rho: float = 0.95
    decoder: str = "mwpm"
    decode_device: str = "GPU"
    compute_mode: str = "shared"
    machine_provider: str = "generic"
    allocation_profile: str = "generic"
    decoder_provider: str = "auto"
    decoder_backend: str = "auto"
    calibration_version: str = "off"
    physical_error: float = 0.001
    calibrated_decode_intercept_s: float = 0.0
    calibrated_decode_distance_exp: float = 0.0
    calibrated_decode_rounds_exp: float = 0.0
    calibrated_decode_batch_exp: float = 0.0
    calibrated_decode_physical_error_exp: float = 0.0
    calibrated_decode_unit_kind: str = ""
    calibrated_decode_source: str = ""
    calibrated_add_neural_model_load: bool = False
    code_family: str = "surface_rotated"
    code_distance: int = 5
    syndrome_bits_per_check: float = 1.0
    feedback_bits_per_data_qubit: float = 1.0
    code_rate: float = 0.0
    hgp_n1: int = 0
    hgp_k1: int = 0
    hgp_n2: int = 0
    hgp_k2: int = 0
    window_rounds: int = 0
    overlap_rounds: int = 0
    commit_delay_rounds: int = 0
    parallel_windows: int = 1
    stream_latency_s: float = 0.0
    feedforward_delay_s: float = 0.0
    decoder_timeout_s: float = 0.0
    logical_error_per_round: float = 0.0
    speculation_accuracy: float = 1.0
    misprediction_penalty_s: float = 0.0
    bp_osd_order: int = 0
    check_weight: int = 0
    variable_degree: int = 0
    syndrome_circuit_depth: int = 0
    ancilla_qubits: int = 0
    loss_detection_rate: float = 0.0
    erasure_conversion_gain: float = 0.0
    code_instances: int = 0
    code_data_qubits: int = 0
    code_checks: int = 0

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class NativeArrivalConfig:
    mode: str = "static"
    horizon_s: float = 0.0
    rate_per_s: float = 0.0
    mmpp_lambda0: float = 0.02
    mmpp_lambda1: float = 0.20
    mmpp_q01: float = 0.02
    mmpp_q10: float = 0.05

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class NativeQualityConfig:
    enabled: bool = False
    p1: float = 0.01
    threshold: float = 0.90
    mode: str = "threshold"

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class NativePlanningConfig:
    enabled: bool = False
    rule: str = "spt"
    max_tasks: int = 32
    max_total_exec: int = 2_000_000
    max_batch_pred_time_s: float = 6.0

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class NativeRuntimeConfig:
    compilation: NativeCompilationConfig = field(default_factory=NativeCompilationConfig)
    qem: NativeQEMConfig = field(default_factory=NativeQEMConfig)
    cutting: NativeCircuitCuttingConfig = field(default_factory=NativeCircuitCuttingConfig)
    qec: NativeQECConfig = field(default_factory=NativeQECConfig)
    arrival: NativeArrivalConfig = field(default_factory=NativeArrivalConfig)
    quality: NativeQualityConfig = field(default_factory=NativeQualityConfig)
    planning: NativePlanningConfig = field(default_factory=NativePlanningConfig)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "compilation": self.compilation.to_dict(),
            "qem": self.qem.to_dict(),
            "cutting": self.cutting.to_dict(),
            "qec": self.qec.to_dict(),
            "arrival": self.arrival.to_dict(),
            "quality": self.quality.to_dict(),
            "planning": self.planning.to_dict(),
        }


@dataclass(frozen=True)
class NativeStageTask:
    stage: str
    device: str
    duration_s: float
    mem_gb: float = 0.0
    qubits: int = 0
    payload_bytes: int = 0
    stage_id: int = 0
    device_base_id: int = 0
    meta: Dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> Dict[str, Any]:
        out = asdict(self)
        out["meta"] = dict(self.meta)
        return out

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "NativeStageTask":
        return cls(
            stage=str(data["stage"]),
            device=str(data["device"]),
            duration_s=float(data["duration_s"]),
            mem_gb=float(data.get("mem_gb", 0.0)),
            qubits=int(data.get("qubits", 0)),
            payload_bytes=int(data.get("payload_bytes", 0)),
            stage_id=int(data.get("stage_id", 0)),
            device_base_id=int(data.get("device_base_id", 0)),
            meta=dict(data.get("meta", {})),
        )


@dataclass(frozen=True)
class NativeJobSpec:
    job_id: int
    arrive_time_s: float
    workload: str
    tasks: Tuple[NativeStageTask, ...]
    meta: Dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "job_id": self.job_id,
            "arrive_time_s": self.arrive_time_s,
            "workload": self.workload,
            "tasks": [t.to_dict() for t in self.tasks],
            "meta": dict(self.meta),
        }

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "NativeJobSpec":
        return cls(
            job_id=int(data["job_id"]),
            arrive_time_s=float(data.get("arrive_time_s", 0.0)),
            workload=str(data.get("workload", "generic")),
            tasks=tuple(NativeStageTask.from_dict(t) for t in data.get("tasks", [])),
            meta=dict(data.get("meta", {})),
        )


@dataclass(frozen=True)
class NativeConfig:
    schema_version: int
    graph: NativeGraphSpec
    sim: NativeSimConfig
    policy: NativePolicyConfig
    runtime: NativeRuntimeConfig = field(default_factory=NativeRuntimeConfig)
    metadata: Dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "schema_version": self.schema_version,
            "graph": self.graph.to_dict(),
            "sim": self.sim.to_dict(),
            "policy": self.policy.to_dict(),
            "runtime": self.runtime.to_dict(),
            "metadata": dict(self.metadata),
        }


@dataclass(frozen=True)
class NativeSummary:
    engine: str
    schema_version: int
    jobs_submitted: int
    jobs_completed: int
    total_time_s: float
    throughput_jobs_per_s: float
    policy: str
    job_end_s: Dict[str, float] = field(default_factory=dict)
    qec_start_s: Dict[str, float] = field(default_factory=dict)
    qec_final_apply_s: Dict[str, float] = field(default_factory=dict)
    makespan_mean_s: float = 0.0
    makespan_p50_s: float = 0.0
    makespan_p95_s: float = 0.0
    makespan_p99_s: float = 0.0
    notes: Tuple[str, ...] = ()
    stage_count: Dict[str, int] = field(default_factory=dict)
    batch_count: Dict[str, int] = field(default_factory=dict)
    device_busy_s: Dict[str, float] = field(default_factory=dict)
    busy_by_base: Dict[str, float] = field(default_factory=dict)
    util_by_base: Dict[str, float] = field(default_factory=dict)
    util_cap_by_base: Dict[str, float] = field(default_factory=dict)
    avg_q_by_base: Dict[str, float] = field(default_factory=dict)
    stage_service_time_s: Dict[str, float] = field(default_factory=dict)
    stage_wait_time_s: Dict[str, float] = field(default_factory=dict)
    orchestration_time_s: float = 0.0
    subroutine_service_time_s: Dict[str, float] = field(default_factory=dict)
    subroutine_wait_time_s: Dict[str, float] = field(default_factory=dict)
    qec_stage_bottleneck_service: str = ""
    qec_stage_bottleneck_wait: str = ""
    qec_fluid_stall_overhead_s: float = 0.0
    qec_fluid_rounds_total: float = 0.0
    qec_fluid_service_equiv_s: Dict[str, float] = field(default_factory=dict)
    qec_fluid_rho: Dict[str, float] = field(default_factory=dict)
    qec_fluid_rho_peak: Dict[str, float] = field(default_factory=dict)
    qec_fluid_active_dqc_peak: int = 0
    subroutine_memory_peak_gb: Dict[str, float] = field(default_factory=dict)
    subroutine_buffer_peak_bytes: Dict[str, int] = field(default_factory=dict)
    qec_debug_counters: Dict[str, int] = field(default_factory=dict)
    reservation_trace_metadata: Dict[str, Any] = field(default_factory=dict)
    reservation_trace: Tuple[Dict[str, Any], ...] = ()

    def to_dict(self) -> Dict[str, Any]:
        return {
            "engine": self.engine,
            "schema_version": self.schema_version,
            "jobs_submitted": self.jobs_submitted,
            "jobs_completed": self.jobs_completed,
            "job_end_s": dict(self.job_end_s),
            "qec_start_s": dict(self.qec_start_s),
            "qec_final_apply_s": dict(self.qec_final_apply_s),
            "total_time_s": self.total_time_s,
            "throughput_jobs_per_s": self.throughput_jobs_per_s,
            "policy": self.policy,
            "makespan_mean_s": self.makespan_mean_s,
            "makespan_p50_s": self.makespan_p50_s,
            "makespan_p95_s": self.makespan_p95_s,
            "makespan_p99_s": self.makespan_p99_s,
            "notes": list(self.notes),
            "stage_count": dict(self.stage_count),
            "batch_count": dict(self.batch_count),
            "device_busy_s": dict(self.device_busy_s),
            "busy_by_base": dict(self.busy_by_base),
            "util_by_base": dict(self.util_by_base),
            "util_cap_by_base": dict(self.util_cap_by_base),
            "avg_q_by_base": dict(self.avg_q_by_base),
            "stage_service_time_s": dict(self.stage_service_time_s),
            "stage_wait_time_s": dict(self.stage_wait_time_s),
            "orchestration_time_s": self.orchestration_time_s,
            "subroutine_service_time_s": dict(self.subroutine_service_time_s),
            "subroutine_wait_time_s": dict(self.subroutine_wait_time_s),
            "qec_stage_bottleneck_service": self.qec_stage_bottleneck_service,
            "qec_stage_bottleneck_wait": self.qec_stage_bottleneck_wait,
            "qec_fluid_stall_overhead_s": self.qec_fluid_stall_overhead_s,
            "qec_fluid_rounds_total": self.qec_fluid_rounds_total,
            "qec_fluid_service_equiv_s": dict(self.qec_fluid_service_equiv_s),
            "qec_fluid_rho": dict(self.qec_fluid_rho),
            "qec_fluid_rho_peak": dict(self.qec_fluid_rho_peak),
            "qec_fluid_active_dqc_peak": self.qec_fluid_active_dqc_peak,
            "subroutine_memory_peak_gb": dict(self.subroutine_memory_peak_gb),
            "subroutine_buffer_peak_bytes": dict(self.subroutine_buffer_peak_bytes),
            "qec_debug_counters": dict(self.qec_debug_counters),
            "reservation_trace_metadata": dict(self.reservation_trace_metadata),
            "reservation_trace": [dict(row) for row in self.reservation_trace],
        }

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "NativeSummary":
        return cls(
            engine=str(data.get("engine", "")),
            schema_version=int(data.get("schema_version", 1)),
            jobs_submitted=int(data.get("jobs_submitted", 0)),
            jobs_completed=int(data.get("jobs_completed", 0)),
            job_end_s={str(k): float(v) for k, v in dict(data.get("job_end_s", {})).items()},
            qec_start_s={str(k): float(v) for k, v in dict(data.get("qec_start_s", {})).items()},
            qec_final_apply_s={str(k): float(v) for k, v in dict(data.get("qec_final_apply_s", {})).items()},
            total_time_s=float(data.get("total_time_s", 0.0)),
            throughput_jobs_per_s=float(data.get("throughput_jobs_per_s", 0.0)),
            policy=str(data.get("policy", "")),
            makespan_mean_s=float(data.get("makespan_mean_s", 0.0)),
            makespan_p50_s=float(data.get("makespan_p50_s", 0.0)),
            makespan_p95_s=float(data.get("makespan_p95_s", 0.0)),
            makespan_p99_s=float(data.get("makespan_p99_s", 0.0)),
            notes=tuple(str(x) for x in data.get("notes", [])),
            stage_count={str(k): int(v) for k, v in dict(data.get("stage_count", {})).items()},
            batch_count={str(k): int(v) for k, v in dict(data.get("batch_count", {})).items()},
            device_busy_s={str(k): float(v) for k, v in dict(data.get("device_busy_s", {})).items()},
            busy_by_base={str(k): float(v) for k, v in dict(data.get("busy_by_base", {})).items()},
            util_by_base={str(k): float(v) for k, v in dict(data.get("util_by_base", {})).items()},
            util_cap_by_base={str(k): float(v) for k, v in dict(data.get("util_cap_by_base", {})).items()},
            avg_q_by_base={str(k): float(v) for k, v in dict(data.get("avg_q_by_base", {})).items()},
            stage_service_time_s={str(k): float(v) for k, v in dict(data.get("stage_service_time_s", {})).items()},
            stage_wait_time_s={str(k): float(v) for k, v in dict(data.get("stage_wait_time_s", {})).items()},
            orchestration_time_s=float(data.get("orchestration_time_s", 0.0)),
            subroutine_service_time_s={str(k): float(v) for k, v in dict(data.get("subroutine_service_time_s", {})).items()},
            subroutine_wait_time_s={str(k): float(v) for k, v in dict(data.get("subroutine_wait_time_s", {})).items()},
            qec_stage_bottleneck_service=str(data.get("qec_stage_bottleneck_service", "")),
            qec_stage_bottleneck_wait=str(data.get("qec_stage_bottleneck_wait", "")),
            qec_fluid_stall_overhead_s=float(data.get("qec_fluid_stall_overhead_s", 0.0)),
            qec_fluid_rounds_total=float(data.get("qec_fluid_rounds_total", 0.0)),
            qec_fluid_service_equiv_s={str(k): float(v) for k, v in dict(data.get("qec_fluid_service_equiv_s", {})).items()},
            qec_fluid_rho={str(k): float(v) for k, v in dict(data.get("qec_fluid_rho", {})).items()},
            qec_fluid_rho_peak={str(k): float(v) for k, v in dict(data.get("qec_fluid_rho_peak", {})).items()},
            qec_fluid_active_dqc_peak=int(data.get("qec_fluid_active_dqc_peak", 0)),
            subroutine_memory_peak_gb={str(k): float(v) for k, v in dict(data.get("subroutine_memory_peak_gb", {})).items()},
            subroutine_buffer_peak_bytes={str(k): int(v) for k, v in dict(data.get("subroutine_buffer_peak_bytes", {})).items()},
            qec_debug_counters={str(k): int(v) for k, v in dict(data.get("qec_debug_counters", {})).items()},
            reservation_trace_metadata={
                str(k): v for k, v in dict(data.get("reservation_trace_metadata", {})).items()
            },
            reservation_trace=tuple(
                {str(k): v for k, v in dict(row).items()}
                for row in data.get("reservation_trace", [])
            ),
        )


__all__ = [
    "NativeConfig",
    "NativeEdgeSpec",
    "NativeGraphSpec",
    "NativeJobSpec",
    "NativeNodeSpec",
    "NativeCompilationConfig",
    "NativeQEMConfig",
    "NativeCircuitCuttingConfig",
    "NativeQECConfig",
    "NativeRuntimeConfig",
    "NativeArrivalConfig",
    "NativeQualityConfig",
    "NativePlanningConfig",
    "NativePolicyConfig",
    "NativeSimConfig",
    "NativeStageTask",
    "NativeSummary",
]
