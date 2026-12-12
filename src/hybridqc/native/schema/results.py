"""Native scheduler diagnostics and simulation summary schemas."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


@dataclass(frozen=True)
class NativeSchedulerDiagnostics:
    engine: str = "v2"
    execution: str = "microstep"
    explicit_kernel_steps: int = 0
    boundary_reason_count: dict[str, int] = field(default_factory=dict)
    domain_merges: int = 0
    domain_splits: int = 0
    max_resident_scheduler_objects: int = 0

    def to_dict(self) -> dict[str, Any]:
        return {
            "engine": self.engine,
            "execution": self.execution,
            "explicit_kernel_steps": self.explicit_kernel_steps,
            "boundary_reason_count": dict(self.boundary_reason_count),
            "domain_merges": self.domain_merges,
            "domain_splits": self.domain_splits,
            "max_resident_scheduler_objects": self.max_resident_scheduler_objects,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> NativeSchedulerDiagnostics:
        return cls(
            engine=str(data.get("engine", "v2")),
            execution=str(data.get("execution", "microstep")),
            explicit_kernel_steps=int(data.get("explicit_kernel_steps", 0)),
            boundary_reason_count={
                str(k): int(v) for k, v in dict(data.get("boundary_reason_count", {})).items()
            },
            domain_merges=int(data.get("domain_merges", 0)),
            domain_splits=int(data.get("domain_splits", 0)),
            max_resident_scheduler_objects=int(data.get("max_resident_scheduler_objects", 0)),
        )


@dataclass(frozen=True)
class NativeSummary:
    engine: str
    schema_version: int
    jobs_submitted: int
    jobs_completed: int
    total_time_s: float
    throughput_jobs_per_s: float
    policy: str
    job_end_s: dict[str, float] = field(default_factory=dict)
    qec_start_s: dict[str, float] = field(default_factory=dict)
    qec_final_apply_s: dict[str, float] = field(default_factory=dict)
    makespan_mean_s: float = 0.0
    makespan_p50_s: float = 0.0
    makespan_p95_s: float = 0.0
    makespan_p99_s: float = 0.0
    notes: tuple[str, ...] = ()
    stage_count: dict[str, int] = field(default_factory=dict)
    batch_count: dict[str, int] = field(default_factory=dict)
    device_busy_s: dict[str, float] = field(default_factory=dict)
    busy_by_base: dict[str, float] = field(default_factory=dict)
    util_by_base: dict[str, float] = field(default_factory=dict)
    util_cap_by_base: dict[str, float] = field(default_factory=dict)
    avg_q_by_base: dict[str, float] = field(default_factory=dict)
    stage_service_time_s: dict[str, float] = field(default_factory=dict)
    stage_wait_time_s: dict[str, float] = field(default_factory=dict)
    orchestration_time_s: float = 0.0
    subroutine_service_time_s: dict[str, float] = field(default_factory=dict)
    subroutine_wait_time_s: dict[str, float] = field(default_factory=dict)
    qec_stage_bottleneck_service: str = ""
    qec_stage_bottleneck_wait: str = ""
    qec_fluid_stall_overhead_s: float = 0.0
    qec_fluid_rounds_total: float = 0.0
    qec_fluid_service_equiv_s: dict[str, float] = field(default_factory=dict)
    qec_fluid_rho: dict[str, float] = field(default_factory=dict)
    qec_fluid_rho_peak: dict[str, float] = field(default_factory=dict)
    qec_fluid_active_dqc_peak: int = 0
    subroutine_memory_peak_gb: dict[str, float] = field(default_factory=dict)
    subroutine_buffer_peak_bytes: dict[str, int] = field(default_factory=dict)
    qec_debug_counters: dict[str, int] = field(default_factory=dict)
    reservation_trace_metadata: dict[str, Any] = field(default_factory=dict)
    reservation_trace: tuple[dict[str, Any], ...] = ()
    scheduler_diagnostics: NativeSchedulerDiagnostics = field(
        default_factory=NativeSchedulerDiagnostics
    )

    def to_dict(self) -> dict[str, Any]:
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
            "scheduler_diagnostics": self.scheduler_diagnostics.to_dict(),
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> NativeSummary:
        return cls(
            engine=str(data.get("engine", "")),
            schema_version=int(data.get("schema_version", 1)),
            jobs_submitted=int(data.get("jobs_submitted", 0)),
            jobs_completed=int(data.get("jobs_completed", 0)),
            job_end_s={str(k): float(v) for k, v in dict(data.get("job_end_s", {})).items()},
            qec_start_s={str(k): float(v) for k, v in dict(data.get("qec_start_s", {})).items()},
            qec_final_apply_s={
                str(k): float(v) for k, v in dict(data.get("qec_final_apply_s", {})).items()
            },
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
            device_busy_s={
                str(k): float(v) for k, v in dict(data.get("device_busy_s", {})).items()
            },
            busy_by_base={str(k): float(v) for k, v in dict(data.get("busy_by_base", {})).items()},
            util_by_base={str(k): float(v) for k, v in dict(data.get("util_by_base", {})).items()},
            util_cap_by_base={
                str(k): float(v) for k, v in dict(data.get("util_cap_by_base", {})).items()
            },
            avg_q_by_base={
                str(k): float(v) for k, v in dict(data.get("avg_q_by_base", {})).items()
            },
            stage_service_time_s={
                str(k): float(v) for k, v in dict(data.get("stage_service_time_s", {})).items()
            },
            stage_wait_time_s={
                str(k): float(v) for k, v in dict(data.get("stage_wait_time_s", {})).items()
            },
            orchestration_time_s=float(data.get("orchestration_time_s", 0.0)),
            subroutine_service_time_s={
                str(k): float(v) for k, v in dict(data.get("subroutine_service_time_s", {})).items()
            },
            subroutine_wait_time_s={
                str(k): float(v) for k, v in dict(data.get("subroutine_wait_time_s", {})).items()
            },
            qec_stage_bottleneck_service=str(data.get("qec_stage_bottleneck_service", "")),
            qec_stage_bottleneck_wait=str(data.get("qec_stage_bottleneck_wait", "")),
            qec_fluid_stall_overhead_s=float(data.get("qec_fluid_stall_overhead_s", 0.0)),
            qec_fluid_rounds_total=float(data.get("qec_fluid_rounds_total", 0.0)),
            qec_fluid_service_equiv_s={
                str(k): float(v) for k, v in dict(data.get("qec_fluid_service_equiv_s", {})).items()
            },
            qec_fluid_rho={
                str(k): float(v) for k, v in dict(data.get("qec_fluid_rho", {})).items()
            },
            qec_fluid_rho_peak={
                str(k): float(v) for k, v in dict(data.get("qec_fluid_rho_peak", {})).items()
            },
            qec_fluid_active_dqc_peak=int(data.get("qec_fluid_active_dqc_peak", 0)),
            subroutine_memory_peak_gb={
                str(k): float(v) for k, v in dict(data.get("subroutine_memory_peak_gb", {})).items()
            },
            subroutine_buffer_peak_bytes={
                str(k): int(v)
                for k, v in dict(data.get("subroutine_buffer_peak_bytes", {})).items()
            },
            qec_debug_counters={
                str(k): int(v) for k, v in dict(data.get("qec_debug_counters", {})).items()
            },
            reservation_trace_metadata={
                str(k): v for k, v in dict(data.get("reservation_trace_metadata", {})).items()
            },
            reservation_trace=tuple(
                {str(k): v for k, v in dict(row).items()}
                for row in data.get("reservation_trace", [])
            ),
            scheduler_diagnostics=NativeSchedulerDiagnostics.from_dict(
                dict(data.get("scheduler_diagnostics", {}))
            ),
        )
