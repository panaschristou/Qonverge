"""Graph-based HCU simulator with arrival-driven jobs and GMP scheduling."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Dict, List, Optional
from types import SimpleNamespace

import copy
import csv
import heapq
import math
import random

from hybridqc.simulator.workloads.arrivals import MMPP2Cfg, generate_mmpp2_arrivals, generate_poisson_arrivals
from hybridqc.simulator.policies.batching import (
    ABO,
    ABOConfig,
    GMPCfg,
    GMPPolicy,
    HOBA,
    HOBAConfig,
    TimeoutBatchCfg,
    TimeoutBatchPolicy,
)
from hybridqc.simulator.policies import FIFOPolicy, MaxPressureCfg, MaxPressurePolicy, PolicyBase
from hybridqc.subroutines.qec_runtime import (
    QECConfig,
    QEC_FLUID_LINK_COMPETE_STAGES,
    QEC_STAGES,
    validate_qec_config,
    ensure_qec_state,
    handle_after_apply,
    handle_after_dqc,
    qec_decode_time_s,
    qec_next_stage,
    qec_stage_queue_decode_endpoint_coupling,
    qec_stage_queue_completion_s,
    qec_stage_queue_downstream_backpressure_weight,
    qec_stage_queue_effective_duration_s,
    qec_stage_queue_heavy_shared_tail_s,
    qec_stage_queue_light_single_shared_tail_s,
    qec_stage_queue_retention_s,
    qec_stage_queue_retention_variant,
    qec_stage_queue_stage_capacities,
    qec_syndrome_bytes,
    qec_feedback_bytes,
    qec_uses_auto_stage_queue_fluid,
    qec_uses_chunked_stage_queue_fluid,
    qec_uses_dynamic_fluid,
    qec_uses_fluid,
    qec_uses_full_stage,
    qec_uses_shared_resource_slack_fluid,
    qec_uses_stage_queue_fluid,
)
from hybridqc.subroutines.registry import SUBROUTINE_STAGE_GROUPS
from hybridqc.subroutines.compilation import (
    COMPILATION_STAGES,
    CompilationConfig,
    compilation_next_stage,
    complete_compilation,
    ensure_compilation_state,
    needs_compilation,
    note_send_dqc,
    payload_bytes as compilation_payload_bytes,
    start_compilation,
    validate_compilation_config,
)
from hybridqc.subroutines.circuit_cutting import (
    CUT_POST_STAGES,
    CUT_PRE_STAGES,
    CUTTING_STAGES,
    CircuitCuttingConfig,
    cutting_next_post_stage,
    cutting_next_pre_stage,
    ensure_cutting_state,
    exec_multiplier as cutting_exec_multiplier,
    fragment_qubits as cutting_fragment_qubits,
    payload_bytes as cutting_payload_bytes,
    mark_post_completed as mark_cutting_post_completed,
    mark_prepared as mark_cutting_prepared,
    needs_pre as cutting_needs_pre,
    scheduler_fragments as cutting_scheduler_fragments,
    scheduling_mode as cutting_scheduling_mode,
    validate_cutting_config,
)
from hybridqc.subroutines.qem import (
    QEM_POST_STAGES,
    QEM_PRE_STAGES,
    QEM_STAGES,
    QEMConfig,
    ensure_qem_state,
    exec_multiplier as qem_exec_multiplier,
    mark_applied as mark_qem_applied,
    mark_calibrated as mark_qem_calibrated,
    needs_calibration as qem_needs_calibration,
    payload_bytes as qem_payload_bytes,
    qem_next_post_stage,
    qem_next_pre_stage,
    validate_qem_config,
)
from .reporting import interval_overlap, interval_total, merge_intervals, qstats, quantile
from .routing import TX_STAGES, stage_to_base
from hybridqc.simulator.engine.runtime import resolve_stage_device_and_duration
from .resource_state import (
    Event,
    Resource,
    RunningTask,
    SimConfig,
    StepConfig,
    Task,
    normalize_dqc_allocation_mode,
)
from hybridqc.hcu.devices import Node
from hybridqc.hcu.runtime_profiles import (
    ClassicalRuntimeModel,
    ControlRuntimeModel,
    DWaveQAModel,
    IBMDQCModel,
    StageRuntimeModel,
)
from hybridqc.hcu.topology import HCUCompleteGraph
from hybridqc.simulator.grounding import GroundingContext
from hybridqc.subroutines.quality import (
    BacklogAwareLoadSheddingModel,
    QualityModelBase,
    TimeToTargetQualityModel,
    ensure_job_quality_metadata,
    job_size_penalty,
)
from hybridqc.simulator.workloads.spec import Device, JobSpec, STAGES, Stage

_BASE_NODES = ("QA_CTRL", "DQC_CTRL", "CPU", "GPU", "QA", "DQC", "QEC_DEDICATED")
_RUNTIME_META_PREFIXES = ("qec_", "compilation_", "cutting_", "qem_")
_RUNTIME_META_KEYS = {
    "qa_node",
    "dqc_node",
    "qa_ctrl_node",
    "dqc_ctrl_node",
    "payload_bytes",
    "skip_dqc",
    "dqc_send_count",
    "qem_post_pending",
    "cutting_post_pending",
    "dqc_segment_id",
    "cutting_child_pending",
    "cutting_child_resume_idx",
}

ORCH_STAGES = (
    "SEND_QA",
    "RECV_QA",
    "SEND_DQC",
    "RECV_DQC",
    "QA_CTRL_PROGRAM",
    "QA_CTRL_READOUT",
    "DQC_CTRL_STAGE",
    "DQC_CTRL_READOUT",
    "QA_BATCH",
    "DQC_BATCH",
    "QEC_READOUT",
    "QEC_SYNDROME_TX",
    "QEC_FEEDBACK_TX",
    "QEC_CTRL_APPLY",
    "COMPILATION_ANALYZE",
    "COMPILATION_ROUTE",
    "COMPILATION_IR_TX",
    "CUT_SELECT",
    "CUT_METADATA_TX",
    "CUT_PREPARE",
    "CUT_RESULT_TX",
    "CUT_RECONSTRUCT",
    "QEM_CALIBRATE",
    "QEM_CALIB_TX",
    "QEM_APPLY",
)


@dataclass(frozen=True)
class QADQCRoutingDecision:
    action: str = "continue"  # continue | skip | reroute
    reason: str = ""
    extra_reads: int = 0
    target_reads: int = 0
    predicted_qa_finish_s: float = 0.0
    predicted_dqc_ready_s: float = 0.0


class HCUGraphSim:
    def __init__(
        self,
        graph: HCUCompleteGraph,
        qa_model: DWaveQAModel,
        dqc_model: IBMDQCModel,
        policy: PolicyBase,
        classical: ClassicalRuntimeModel = ClassicalRuntimeModel(),
        stage_model: StageRuntimeModel = StageRuntimeModel(),
        control_runtime: ControlRuntimeModel = ControlRuntimeModel(),
        host_model: str = "ops",
        circuit_model: str = "depth",
        cfg: SimConfig = SimConfig(),
        qec: QECConfig = QECConfig(),
        compilation: CompilationConfig = CompilationConfig(),
        cutting: CircuitCuttingConfig = CircuitCuttingConfig(),
        qem: QEMConfig = QEMConfig(),
        quality_model: Optional[Any] = None,
        allow_qpu_link: bool = False,
    ):
        self.graph = graph
        self.qa_model = qa_model
        self.dqc_model = dqc_model
        self.classical_model = classical
        self.stage_model = stage_model
        self.control_runtime_model = control_runtime
        # host_model: "ops" (preferred) or "time" (fallback to t_*_cpu_s/t_*_gpu_s)
        # circuit_model: "depth" (preferred) or "gates" (use gate counts)
        self.host_model = host_model
        self.circuit_model = circuit_model
        self.policy = policy
        self.cfg = cfg
        self.qec_cfg = qec
        self.compilation_cfg = compilation
        self.cutting_cfg = cutting
        self.qem_cfg = qem
        self.rng = random.Random(cfg.seed)
        self.grounding = GroundingContext.from_config(cfg)
        self.quality_model = quality_model
        self.allow_qpu_link = allow_qpu_link

        self.resources: Dict[Device, Resource] = {
            n: Resource(
                n,
                graph.nodes[n].num_devices,
                memory_gb=graph.nodes[n].memory_gb,
                qubits=graph.nodes[n].qubits,
            )
            for n in graph.nodes
        }
        self.node_groups: Dict[str, List[str]] = {}
        for name in self.resources:
            base = self._base_node_name(name)
            self.node_groups.setdefault(base, []).append(name)
        for base in self.node_groups:
            self.node_groups[base].sort()

        self.now = 0.0
        self._seq = 0
        self._evq: List[Event] = []

        self.job_start: Dict[int, float] = {}
        self.job_end: Dict[int, float] = {}
        self.device_busy: Dict[Device, float] = {n: 0.0 for n in self.resources}
        self.queue_area: Dict[Device, float] = {n: 0.0 for n in self.resources}
        self.busy_wall_by_base: Dict[str, float] = {base: 0.0 for base in self.node_groups}

        self.stage_waits: Dict[Stage, List[float]] = {s: [] for s in STAGES}
        self.stage_waits.update({"QA_BATCH": [], "DQC_BATCH": []})
        self.batch_counts: Dict[Stage, int] = {"QA_BATCH": 0, "DQC_BATCH": 0}
        self.dqc_skipped_jobs: set[int] = set()
        self.dqc_skipped_quality_jobs: set[int] = set()
        self.dqc_skipped_load_shed_jobs: set[int] = set()

        self.jobs_by_id: Dict[int, JobSpec] = {}
        self.stage_service_time: Dict[Stage, float] = {}
        self.stage_wait_time: Dict[Stage, float] = {}
        self.wait_time_by_base: Dict[str, float] = {base: 0.0 for base in self.node_groups}
        self.service_time_by_base: Dict[str, float] = {base: 0.0 for base in self.node_groups}
        self.job_task_log: Dict[int, List[Dict[str, Any]]] = {}
        self.subroutine_compute_memory_inflight_gb: Dict[str, float] = {
            name: 0.0 for name in SUBROUTINE_STAGE_GROUPS
        }
        self.subroutine_compute_memory_peak_gb: Dict[str, float] = {
            name: 0.0 for name in SUBROUTINE_STAGE_GROUPS
        }
        self.subroutine_buffer_inflight_bytes: Dict[str, int] = {
            name: 0 for name in SUBROUTINE_STAGE_GROUPS
        }
        self.subroutine_buffer_peak_bytes: Dict[str, int] = {
            name: 0 for name in SUBROUTINE_STAGE_GROUPS
        }
        self.subroutine_memory_inflight_gb: Dict[str, float] = {
            name: 0.0 for name in SUBROUTINE_STAGE_GROUPS
        }
        self.subroutine_memory_peak_gb: Dict[str, float] = {
            name: 0.0 for name in SUBROUTINE_STAGE_GROUPS
        }
        self.qec_fluid_stall_overhead_s: float = 0.0
        self.qec_fluid_rounds_total: float = 0.0
        self.qec_fluid_service_equiv_s: Dict[str, float] = {
            "ctrl": 0.0,
            "decode": 0.0,
            "syndrome_link": 0.0,
            "feedback_link": 0.0,
        }
        self.qec_fluid_rho: Dict[str, float] = {
            "ctrl": 0.0,
            "decode": 0.0,
            "syndrome_link": 0.0,
            "feedback_link": 0.0,
        }
        self.qec_fluid_rho_peak: Dict[str, float] = {
            "ctrl": 0.0,
            "decode": 0.0,
            "syndrome_link": 0.0,
            "feedback_link": 0.0,
        }
        self._qec_fluid_rate_sum: Dict[str, float] = {
            "ctrl": 0.0,
            "decode": 0.0,
            "syndrome_link": 0.0,
            "feedback_link": 0.0,
        }
        self._qec_fluid_active_dqc: int = 0
        self._qec_fluid_active_dqc_peak: int = 0
        self._qec_fluid_precomputed_ready: bool = False
        self._internal_job_seq: int = -1
        self._dqc_reserved_qubits: Dict[str, Dict[int, int]] = {name: {} for name in self._group_names("DQC")}
        self._dqc_cohort_start_time: Dict[str, Optional[float]] = {
            name: None for name in self._group_names("DQC")
        }
        self._dqc_partitions: Dict[str, List[Optional[int]]] = {}
        self._dqc_partition_sizes: Dict[str, List[int]] = {}
        for name in self._group_names("DQC"):
            parts = max(1, int(self.cfg.dqc_partition_count))
            if self.resources[name].qubits > 0:
                if int(self.cfg.dqc_partition_qubits) > 0:
                    part_q = max(1, int(self.cfg.dqc_partition_qubits))
                    sizes = [part_q for _ in range(parts)]
                else:
                    base_q = max(1, self.resources[name].qubits // parts)
                    sizes = [base_q for _ in range(parts)]
                    rem = max(0, self.resources[name].qubits - sum(sizes))
                    for idx in range(rem):
                        sizes[idx % parts] += 1
            else:
                sizes = [0 for _ in range(parts)]
            self._dqc_partitions[name] = [None for _ in range(parts)]
            self._dqc_partition_sizes[name] = sizes

        self._validate_graph()
        self._validate_sim_config()
        self._validate_qec_config()
        self._validate_subroutine_configs()

    def queue_plus_running(self, node: Node) -> int:
        total = 0
        for name in self._group_names(node):
            r = self.resources[name]
            total += len(r.queue) + r.devices_in_use
        return total

    def _validate_graph(self) -> None:
        for (src, dst) in self.graph.edges:
            base_src = self._base_node_name(src)
            base_dst = self._base_node_name(dst)
            if base_src in ("CPU", "GPU") and base_dst in ("QA", "DQC"):
                raise ValueError(f"Direct host->QPU edge detected: {src}->{dst}")
            if base_src in ("QA", "DQC") and base_dst in ("CPU", "GPU"):
                raise ValueError(f"Direct QPU->host edge detected: {src}->{dst}")
            if (
                not self.allow_qpu_link
                and base_src in ("QA", "DQC")
                and base_dst in ("QA", "DQC")
                and base_src != base_dst
            ):
                raise ValueError(f"Direct QPU->QPU edge detected: {src}->{dst}")

    def _validate_sim_config(self) -> None:
        normalize_dqc_allocation_mode(self.cfg.dqc_allocation_mode)
        if int(self.cfg.dqc_partition_count) <= 0:
            raise ValueError("SimConfig dqc_partition_count must be >= 1")
        if int(self.cfg.dqc_partition_qubits) < 0:
            raise ValueError("SimConfig dqc_partition_qubits must be >= 0")

    def _validate_qec_config(self) -> None:
        validate_qec_config(self.qec_cfg)
        if str(self.qec_cfg.compute_mode).strip().lower() == "dedicated":
            if self._base_node_name(self.qec_cfg.decode_device) in ("CPU", "GPU"):
                if "QEC_DEDICATED" in self.graph.nodes:
                    self.qec_cfg.decode_device = "QEC_DEDICATED"
        base = self._base_node_name(self.qec_cfg.decode_device)
        if base not in ("CPU", "GPU", "DQC_CTRL", "QEC_DEDICATED"):
            raise ValueError(f"Unsupported decode_device '{self.qec_cfg.decode_device}'")
        if str(self.qec_cfg.compute_mode).strip().lower() == "dedicated" and base == "QEC_DEDICATED":
            if "QEC_DEDICATED" not in self.graph.nodes:
                raise ValueError("QEC compute_mode='dedicated' requires node 'QEC_DEDICATED' in graph")
            if ("DQC_CTRL", "QEC_DEDICATED") not in self.graph.edges:
                raise ValueError("QEC dedicated decode requires DQC_CTRL->QEC_DEDICATED edge")

    def _validate_subroutine_configs(self) -> None:
        validate_compilation_config(self.compilation_cfg)
        validate_cutting_config(self.cutting_cfg)
        validate_qem_config(self.qem_cfg)
        self.control_runtime_model.validate()
        eff_mode = self.control_runtime_model.control_link_mode()
        if eff_mode == "ctrl_fast":
            if ("QA_CTRL", "DQC_CTRL") not in self.graph.edges:
                raise ValueError("Control mode 'ctrl_fast' requires QA_CTRL->DQC_CTRL edge")
        if eff_mode in ("qpu_direct", "full_bypass"):
            if not self.allow_qpu_link:
                raise ValueError(f"Control mode '{eff_mode}' requires allow_qpu_link=True")
            if ("QA", "DQC") not in self.graph.edges:
                raise ValueError(f"Control mode '{eff_mode}' requires QA->DQC edge")

    def _validate_payloads(self, job: JobSpec) -> None:
        for field in ("qa_in_bytes", "qa_out_bytes", "dqc_in_bytes", "dqc_out_bytes"):
            if getattr(job, field) < 0:
                raise ValueError(f"{field} must be >= 0 for job {job.job_id}")

    def _reset_job_runtime_meta(self, job: JobSpec) -> None:
        to_del = []
        for key in job.meta:
            if key in _RUNTIME_META_KEYS:
                to_del.append(key)
                continue
            if key.startswith(_RUNTIME_META_PREFIXES):
                to_del.append(key)
        for key in to_del:
            del job.meta[key]

    def _assert_qec_complete(self, job: JobSpec) -> None:
        if not self.qec_cfg.enabled:
            return
        if not self._qec_is_full_stage():
            return
        meta = job.meta
        if "qec_total_rounds" not in meta:
            return
        pending = meta.get("qec_pending", 0)
        if pending != 0:
            raise RuntimeError(f"QEC pending count nonzero at job end: {pending}")
        total_rounds = meta.get("qec_total_rounds", 0)
        rounds_done = meta.get("qec_rounds_done", 0)
        if total_rounds and rounds_done != total_rounds:
            raise RuntimeError(
                f"QEC rounds incomplete at job end: {rounds_done}/{total_rounds}"
            )

    def _dqc_allocation_mode(self) -> str:
        return normalize_dqc_allocation_mode(self.cfg.dqc_allocation_mode)

    def _uses_dqc_backend_reservation(self, task: Task) -> bool:
        if task.stage != "DQC" or task.job is None:
            return False
        return True

    def _dqc_hold_until_ctrl_readout(self) -> bool:
        return bool(self.qec_cfg.enabled)

    def _job_reserved_on_dqc(self, job: JobSpec, device: Device) -> bool:
        return int(job.meta.get("dqc_reserved_job_id", -1)) == int(job.job_id) and str(
            job.meta.get("dqc_reserved_device", "")
        ) == str(device)

    def _can_start_dqc_with_backend_mode(self, res: Resource, task: Task) -> bool:
        if task.job is None:
            return res.can_start(task, "DQC")
        job = task.job
        device = str(res.name)
        reserved = self._dqc_reserved_qubits.setdefault(device, {})
        if self._job_reserved_on_dqc(job, device):
            return True

        mode = self._dqc_allocation_mode()
        if mode == "monolithic_exclusive":
            return len(reserved) == 0 and (res.qubits <= 0 or task.qubits <= 0 or task.qubits <= res.qubits)

        if mode == "monolithic_cohort":
            if res.qubits <= 0 or task.qubits <= 0:
                if len(reserved) == 0:
                    return True
                cohort_start = self._dqc_cohort_start_time.get(device)
                return cohort_start is not None and abs(cohort_start - self.now) <= 1e-12
            used = sum(max(0, int(v)) for v in reserved.values())
            if len(reserved) == 0:
                return task.qubits <= res.qubits
            cohort_start = self._dqc_cohort_start_time.get(device)
            if cohort_start is None or abs(cohort_start - self.now) > 1e-12:
                return False
            return (used + task.qubits) <= res.qubits

        if mode == "monolithic_multiprogramming":
            if res.qubits <= 0 or task.qubits <= 0:
                return True
            used = sum(max(0, int(v)) for v in reserved.values())
            return (used + task.qubits) <= res.qubits

        parts = self._dqc_partitions.get(device, [])
        sizes = self._dqc_partition_sizes.get(device, [])
        for idx, owner in enumerate(parts):
            if owner is not None:
                continue
            cap = sizes[idx] if idx < len(sizes) else 0
            if cap <= 0 or task.qubits <= 0 or task.qubits <= cap:
                return True
        return False

    def _reserve_dqc_region(self, task: Task) -> None:
        if not self._uses_dqc_backend_reservation(task) or task.job is None:
            return
        job = task.job
        device = str(task.device)
        if self._job_reserved_on_dqc(job, device):
            return

        mode = self._dqc_allocation_mode()
        reserved = self._dqc_reserved_qubits.setdefault(device, {})
        reserved_was_empty = len(reserved) == 0
        if mode == "partitioned_exclusive":
            parts = self._dqc_partitions.setdefault(device, [])
            sizes = self._dqc_partition_sizes.get(device, [])
            chosen_idx: Optional[int] = None
            for idx, owner in enumerate(parts):
                if owner is not None:
                    continue
                cap = sizes[idx] if idx < len(sizes) else 0
                if cap <= 0 or task.qubits <= 0 or task.qubits <= cap:
                    chosen_idx = idx
                    break
            if chosen_idx is None:
                raise RuntimeError(f"No free DQC partition available on {device} for job {job.job_id}")
            parts[chosen_idx] = int(job.job_id)
            reserved_q = sizes[chosen_idx] if chosen_idx < len(sizes) and sizes[chosen_idx] > 0 else task.qubits
            reserved[int(job.job_id)] = max(0, int(reserved_q))
            job.meta["dqc_partition_idx"] = chosen_idx
        else:
            if mode == "monolithic_exclusive" and self.resources[device].qubits > 0:
                reserved[int(job.job_id)] = int(self.resources[device].qubits)
            else:
                reserved[int(job.job_id)] = max(0, int(task.qubits))
            if mode == "monolithic_cohort" and reserved_was_empty:
                self._dqc_cohort_start_time[device] = self.now

        job.meta["dqc_reserved_job_id"] = int(job.job_id)
        job.meta["dqc_reserved_device"] = device
        res = self.resources[device]
        reserved_total = sum(max(0, int(v)) for v in reserved.values())
        if res.qubits > 0:
            res.qubits_in_use = reserved_total

    def _release_dqc_region(self, job: JobSpec) -> None:
        device = str(job.meta.get("dqc_reserved_device", ""))
        if not device or device not in self.resources:
            return
        reserved = self._dqc_reserved_qubits.setdefault(device, {})
        reserved.pop(int(job.job_id), None)
        if self._dqc_allocation_mode() == "partitioned_exclusive":
            idx = job.meta.get("dqc_partition_idx")
            if isinstance(idx, int):
                parts = self._dqc_partitions.get(device, [])
                if 0 <= idx < len(parts) and parts[idx] == int(job.job_id):
                    parts[idx] = None
        if len(reserved) == 0:
            self._dqc_cohort_start_time[device] = None
        res = self.resources[device]
        if res.qubits > 0:
            res.qubits_in_use = sum(max(0, int(v)) for v in reserved.values())
        for key in ("dqc_reserved_job_id", "dqc_reserved_device", "dqc_partition_idx"):
            if key in job.meta:
                del job.meta[key]

    def _cutting_uses_fragmented_scheduling(self, job: JobSpec) -> bool:
        if bool(job.meta.get("cutting_child_job", False)):
            return False
        if not self.cutting_cfg.enabled:
            return False
        ensure_cutting_state(job, self.cutting_cfg)
        return cutting_scheduling_mode(job, self.cutting_cfg) == "fragmented"

    def _cutting_uses_spawn_children(self, job: JobSpec) -> bool:
        if bool(job.meta.get("cutting_child_job", False)):
            return False
        if not self.cutting_cfg.enabled:
            return False
        ensure_cutting_state(job, self.cutting_cfg)
        return cutting_scheduling_mode(job, self.cutting_cfg) == "spawn_child_jobs"

    def _cutting_scheduler_loop_count(self, job: JobSpec) -> int:
        if not (self._cutting_uses_fragmented_scheduling(job) or self._cutting_uses_spawn_children(job)):
            return 1
        return max(1, cutting_scheduler_fragments(job, self.cutting_cfg))

    def _enter_dqc_segment(self, job: JobSpec) -> None:
        seg_id = int(job.meta.get("dqc_segment_id", 0)) + 1
        job.meta["dqc_segment_id"] = seg_id
        for key in (
            "qec_total_rounds",
            "qec_round_exec_s",
            "qec_rounds_done",
            "qec_pending",
            "qec_wait_round",
            "qec_wait_final",
            "qec_decoder",
            "qec_decode_runs",
            "qec_decode_warm",
            "qec_exec_total_s",
            "qec_segment_id",
            "qec_fluid_decode_warm",
        ):
            if key in job.meta:
                del job.meta[key]
        if self._cutting_uses_fragmented_scheduling(job):
            loops = self._cutting_scheduler_loop_count(job)
            job.meta["cutting_sched_loops_total"] = loops
            job.meta["cutting_sched_loops_remaining"] = loops
        else:
            for key in ("cutting_sched_loops_total", "cutting_sched_loops_remaining"):
                if key in job.meta:
                    del job.meta[key]
        if not self._cutting_uses_spawn_children(job):
            for key in ("cutting_child_pending", "cutting_child_resume_idx"):
                if key in job.meta:
                    del job.meta[key]

    def _find_prev_stage_idx(self, job: JobSpec, idx: int, target: Stage) -> Optional[int]:
        for j in range(idx - 1, -1, -1):
            if self._stage_at(job, j) == target:
                return j
        return None

    def _advance_cutting_fragment_loop(self, job: JobSpec, readout_idx: int) -> bool:
        if not self._cutting_uses_fragmented_scheduling(job):
            return False
        if self._qec_is_full_stage():
            return False
        remaining = int(job.meta.get("cutting_sched_loops_remaining", 1))
        if remaining <= 1:
            job.meta["cutting_sched_loops_remaining"] = 0
            return False
        ctrl_idx = self._find_prev_stage_idx(job, readout_idx, "DQC_CTRL_STAGE")
        if ctrl_idx is None:
            return False
        job.meta["cutting_sched_loops_remaining"] = remaining - 1
        self._enqueue_stage_at(job, ctrl_idx)
        return True

    def _next_stage_idx_matching(self, job: JobSpec, idx: int, target: Stage) -> Optional[int]:
        pipeline = self._job_pipeline(job)
        for j in range(idx + 1, len(pipeline)):
            if pipeline[j] == target:
                return j
        return None

    def _spawn_cutting_child_jobs(self, parent: JobSpec, send_dqc_idx: int) -> None:
        loops = self._cutting_scheduler_loop_count(parent)
        resume_idx = self._next_stage_idx_matching(parent, send_dqc_idx, "DQC_CTRL_READOUT")
        if resume_idx is None:
            raise RuntimeError(f"Could not find DQC_CTRL_READOUT for cut parent job {parent.job_id}")
        parent.meta["cutting_child_pending"] = loops
        parent.meta["cutting_child_resume_idx"] = resume_idx
        fragment_qubits = cutting_fragment_qubits(parent, self.cutting_cfg)
        exec_scale = 1.0 / float(max(1, loops))
        for frag_idx in range(loops):
            child = copy.deepcopy(parent)
            child.job_id = self._internal_job_seq
            self._internal_job_seq -= 1
            child.pipeline = ("DQC_CTRL_STAGE", "DQC", "DQC_CTRL_READOUT")
            child.arrive_time_s = self.now
            child.dqc_logical_qubits = fragment_qubits
            child.meta = {
                "cutting_child_job": True,
                "cutting_child_parent_id": int(parent.job_id),
                "cutting_child_parent_resume_idx": int(resume_idx),
                "cutting_child_fragment_idx": int(frag_idx),
                "logical_parent_job_id": int(parent.job_id),
                "dqc_exec_scale": exec_scale,
            }
            self._enter_dqc_segment(child)
            self._enqueue_stage_at(child, 0)

    def _on_cutting_child_complete(self, child: JobSpec) -> None:
        parent_id = int(child.meta.get("cutting_child_parent_id", -1))
        parent = self.jobs_by_id.get(parent_id)
        if parent is None:
            return
        pending = max(0, int(parent.meta.get("cutting_child_pending", 0)) - 1)
        parent.meta["cutting_child_pending"] = pending
        if pending > 0:
            return
        resume_idx = int(parent.meta.get("cutting_child_resume_idx", -1))
        for key in ("cutting_child_pending", "cutting_child_resume_idx"):
            if key in parent.meta:
                del parent.meta[key]
        if resume_idx < 0:
            raise RuntimeError(f"Cut child completion missing parent resume idx for job {parent.job_id}")
        self._enqueue_after_idx(parent, resume_idx)

    def _track_payload(self, job: JobSpec, label: str, bytes_payload: int) -> None:
        payloads = job.meta.setdefault("payload_bytes", {})
        if label in payloads and payloads[label] != bytes_payload:
            raise RuntimeError(f"Payload size mismatch for {label}: {payloads[label]} vs {bytes_payload}")
        payloads[label] = bytes_payload

    def _stage_subroutine(self, stage: str) -> Optional[str]:
        for name, stages in SUBROUTINE_STAGE_GROUPS.items():
            if stage in stages:
                return name
        return None

    def _subroutine_refresh_memory_peak(self, name: str) -> None:
        cur = self.subroutine_compute_memory_inflight_gb.get(name, 0.0) + (
            float(self.subroutine_buffer_inflight_bytes.get(name, 0)) / 1e9
        )
        self.subroutine_memory_inflight_gb[name] = cur
        self.subroutine_memory_peak_gb[name] = max(self.subroutine_memory_peak_gb.get(name, 0.0), cur)

    def _subroutine_add_compute_mem_gb(self, name: str, mem_gb: float) -> None:
        if mem_gb <= 0.0:
            return
        cur = self.subroutine_compute_memory_inflight_gb.get(name, 0.0) + mem_gb
        self.subroutine_compute_memory_inflight_gb[name] = cur
        self.subroutine_compute_memory_peak_gb[name] = max(self.subroutine_compute_memory_peak_gb.get(name, 0.0), cur)
        self._subroutine_refresh_memory_peak(name)

    def _subroutine_remove_compute_mem_gb(self, name: str, mem_gb: float) -> None:
        if mem_gb <= 0.0:
            return
        cur = max(0.0, self.subroutine_compute_memory_inflight_gb.get(name, 0.0) - mem_gb)
        self.subroutine_compute_memory_inflight_gb[name] = cur
        self._subroutine_refresh_memory_peak(name)

    def _subroutine_add_buffer_bytes(self, name: str, bytes_payload: int) -> None:
        if bytes_payload <= 0:
            return
        cur = self.subroutine_buffer_inflight_bytes.get(name, 0) + int(bytes_payload)
        self.subroutine_buffer_inflight_bytes[name] = cur
        self.subroutine_buffer_peak_bytes[name] = max(self.subroutine_buffer_peak_bytes.get(name, 0), cur)
        self._subroutine_refresh_memory_peak(name)

    def _subroutine_remove_buffer_bytes(self, name: str, bytes_payload: int) -> None:
        if bytes_payload <= 0:
            return
        cur = max(0, self.subroutine_buffer_inflight_bytes.get(name, 0) - int(bytes_payload))
        self.subroutine_buffer_inflight_bytes[name] = cur
        self._subroutine_refresh_memory_peak(name)

    def _payload_bytes_for_task(self, task: Task) -> int:
        if task.job is None:
            return 0
        payloads = task.job.meta.get("payload_bytes", {})
        return int(payloads.get(task.stage, 0))

    def _on_task_start(self, task: Task) -> None:
        subroutine = self._stage_subroutine(task.stage)
        if subroutine is not None:
            self._subroutine_add_compute_mem_gb(subroutine, float(task.mem_gb))
            if task.stage in TX_STAGES:
                # QEC feedback TX first drains decode-output buffer, then in-flight TX
                # contributes transient network buffer pressure.
                if task.stage == "QEC_FEEDBACK_TX":
                    if task.job is not None:
                        self._subroutine_remove_buffer_bytes("qec", qec_feedback_bytes(task.job, self.qec_cfg))
                    if self._base_node_name(self.qec_cfg.decode_device) != "DQC_CTRL":
                        self._subroutine_add_buffer_bytes(subroutine, self._payload_bytes_for_task(task))
                else:
                    self._subroutine_add_buffer_bytes(subroutine, self._payload_bytes_for_task(task))

        if task.job is not None and task.stage == "QEC_DECODE":
            self._subroutine_remove_buffer_bytes("qec", qec_syndrome_bytes(task.job, self.qec_cfg))

    def _on_task_finish(self, task: Task) -> None:
        subroutine = self._stage_subroutine(task.stage)
        if subroutine is None:
            return
        self._subroutine_remove_compute_mem_gb(subroutine, float(task.mem_gb))
        if task.stage in TX_STAGES:
            if task.stage == "QEC_FEEDBACK_TX":
                if self._base_node_name(self.qec_cfg.decode_device) != "DQC_CTRL":
                    self._subroutine_remove_buffer_bytes(subroutine, self._payload_bytes_for_task(task))
            else:
                self._subroutine_remove_buffer_bytes(subroutine, self._payload_bytes_for_task(task))

    def _qec_is_full_stage(self) -> bool:
        return qec_uses_full_stage(self.qec_cfg)

    def _qec_is_fluid(self) -> bool:
        return qec_uses_fluid(self.qec_cfg)

    def _qec_effective_cycle_s(self, job: JobSpec) -> float:
        if self.qec_cfg.cycle_s > 0.0:
            return max(1e-12, float(self.qec_cfg.cycle_s))
        rounds = int(job.meta.get("qec_total_rounds", 0))
        total_exec = float(job.meta.get("qec_exec_total_s", 0.0))
        if rounds > 0 and total_exec > 0.0:
            return max(1e-12, total_exec / float(rounds))
        return 1e-6

    def _qec_fluid_capacity(self, key: str) -> float:
        if key == "ctrl":
            return float(sum(max(1, self.resources[name].num_devices) for name in self._group_names("DQC_CTRL")))
        decode_base = self._base_node_name(self.qec_cfg.decode_device)
        if key == "decode":
            if decode_base == "DQC_CTRL":
                return self._qec_fluid_capacity("ctrl")
            if decode_base in ("CPU", "GPU", "QEC_DEDICATED"):
                return float(sum(max(1, self.resources[name].num_devices) for name in self._group_names(decode_base)))
            return 1.0
        if key in ("syndrome_link", "feedback_link"):
            # Approximate independent DQC_CTRL-edge paths as link parallelism.
            return float(max(1, len(self._group_names("DQC_CTRL"))))
        return 1.0

    def _qec_fluid_penalty(self, rho: float) -> float:
        cap = max(1e-6, min(float(self.qec_cfg.fluid_max_rho), 0.999999))
        x = max(0.0, min(rho, cap))
        return 1.0 / max(1e-6, (1.0 - x))

    def _qec_fluid_refresh_rho(self) -> None:
        if not self._qec_is_fluid():
            return
        if not qec_uses_dynamic_fluid(self.qec_cfg):
            return
        for key in self.qec_fluid_rho:
            cap = self._qec_fluid_capacity(key)
            rho = (self._qec_fluid_rate_sum.get(key, 0.0) / cap) if cap > 0.0 else 0.0
            rho = max(0.0, min(rho, float(self.qec_cfg.fluid_max_rho)))
            self.qec_fluid_rho[key] = rho
            self.qec_fluid_rho_peak[key] = max(self.qec_fluid_rho_peak.get(key, 0.0), rho)

    def _qec_fluid_round_demands(self, job: JobSpec) -> Dict[str, float]:
        ctrl_node = self._get_ctrl_node(job, "DQC_CTRL")
        readout = self.grounding.expected_stage_duration(
            stage="QEC_READOUT",
            resource=ctrl_node,
            base_duration_s=self.control_runtime_model.qec_ctrl_readout_time_s(self.qec_cfg),
        )
        apply = self.grounding.expected_stage_duration(
            stage="QEC_CTRL_APPLY",
            resource=ctrl_node,
            base_duration_s=self.control_runtime_model.qec_ctrl_apply_time_s(self.qec_cfg),
        )
        decode_base_s = self.control_runtime_model.qec_decode_time_s(self.qec_cfg)
        warm_prev = bool(job.meta.get("qec_decode_warm", False))
        if not warm_prev:
            job.meta["qec_decode_warm"] = True
        decode_nominal = qec_decode_time_s(job, self.qec_cfg, decode_base_s, track_state=False)
        if not warm_prev:
            del job.meta["qec_decode_warm"]
        decode_base = self._base_node_name(self.qec_cfg.decode_device)
        decode_device = self._pick_host_node(decode_base)
        decode = self.grounding.expected_stage_duration(
            stage="QEC_DECODE",
            resource=decode_device,
            base_duration_s=decode_nominal,
        )
        syndrome_tx = 0.0
        feedback_tx = 0.0
        if decode_base != "DQC_CTRL":
            host = decode_device
            syndrome_base = self.graph.edge_time_s(ctrl_node, host, qec_syndrome_bytes(job, self.qec_cfg))
            syndrome_link = self.grounding.expected_link_duration(
                stage="QEC_SYNDROME_TX",
                src=ctrl_node,
                dst=host,
                payload_bytes=qec_syndrome_bytes(job, self.qec_cfg),
                base_transfer_s=syndrome_base,
            )
            syndrome_tx = self.grounding.expected_stage_duration(
                stage="QEC_SYNDROME_TX",
                resource=host,
                base_duration_s=syndrome_link,
            )
            feedback_base = self.graph.edge_time_s(host, ctrl_node, qec_feedback_bytes(job, self.qec_cfg))
            feedback_link = self.grounding.expected_link_duration(
                stage="QEC_FEEDBACK_TX",
                src=host,
                dst=ctrl_node,
                payload_bytes=qec_feedback_bytes(job, self.qec_cfg),
                base_transfer_s=feedback_base,
            )
            feedback_tx = self.grounding.expected_stage_duration(
                stage="QEC_FEEDBACK_TX",
                resource=host,
                base_duration_s=feedback_link,
            )
        return {
            "ctrl": max(0.0, readout + apply),
            "decode": max(0.0, decode),
            "syndrome_link": max(0.0, syndrome_tx),
            "feedback_link": max(0.0, feedback_tx),
        }

    def _qec_fluid_stage_queue_completion_s(
        self,
        job: JobSpec,
        rounds: int,
        *,
        decode_endpoint_coupling: Optional[float] = None,
    ) -> float:
        ctrl_node = self._get_ctrl_node(job, "DQC_CTRL")
        readout = self.grounding.expected_stage_duration(
            stage="QEC_READOUT",
            resource=ctrl_node,
            base_duration_s=self.control_runtime_model.qec_ctrl_readout_time_s(self.qec_cfg),
        )
        apply = self.grounding.expected_stage_duration(
            stage="QEC_CTRL_APPLY",
            resource=ctrl_node,
            base_duration_s=self.control_runtime_model.qec_ctrl_apply_time_s(self.qec_cfg),
        )
        decode_base_s = self.control_runtime_model.qec_decode_time_s(self.qec_cfg)
        warm_prev = bool(job.meta.get("qec_decode_warm", False))
        if not warm_prev:
            job.meta["qec_decode_warm"] = True
        decode_nominal = qec_decode_time_s(job, self.qec_cfg, decode_base_s, track_state=False)
        if not warm_prev:
            del job.meta["qec_decode_warm"]

        decode_base = self._base_node_name(self.qec_cfg.decode_device)
        decode_device = self._pick_host_node(decode_base)
        decode = self.grounding.expected_stage_duration(
            stage="QEC_DECODE",
            resource=decode_device,
            base_duration_s=decode_nominal,
        )
        syndrome_tx = 0.0
        feedback_tx = 0.0
        if decode_base != "DQC_CTRL":
            host = decode_device
            syndrome_base = self.graph.edge_time_s(ctrl_node, host, qec_syndrome_bytes(job, self.qec_cfg))
            syndrome_link = self.grounding.expected_link_duration(
                stage="QEC_SYNDROME_TX",
                src=ctrl_node,
                dst=host,
                payload_bytes=qec_syndrome_bytes(job, self.qec_cfg),
                base_transfer_s=syndrome_base,
            )
            syndrome_tx = self.grounding.expected_stage_duration(
                stage="QEC_SYNDROME_TX",
                resource=host,
                base_duration_s=syndrome_link,
            )
            feedback_base = self.graph.edge_time_s(host, ctrl_node, qec_feedback_bytes(job, self.qec_cfg))
            feedback_link = self.grounding.expected_link_duration(
                stage="QEC_FEEDBACK_TX",
                src=host,
                dst=ctrl_node,
                payload_bytes=qec_feedback_bytes(job, self.qec_cfg),
                base_transfer_s=feedback_base,
            )
            feedback_tx = self.grounding.expected_stage_duration(
                stage="QEC_FEEDBACK_TX",
                resource=host,
                base_duration_s=feedback_link,
            )

        capacities = qec_stage_queue_stage_capacities(
            decode_resource_base=decode_base,
            ctrl_capacity=float(self._qec_fluid_capacity("ctrl")),
            decode_capacity=float(self._qec_fluid_capacity("decode")),
            shared_resource_slack=qec_uses_shared_resource_slack_fluid(self.qec_cfg),
            auto_shared_resource_slack=qec_uses_auto_stage_queue_fluid(self.qec_cfg),
            decode_s=decode,
            syndrome_link_s=syndrome_tx,
            feedback_link_s=feedback_tx,
        )
        if decode_endpoint_coupling is None:
            decode_endpoint_coupling = capacities["decode_endpoint_coupling"]
        capacities["decode_endpoint_coupling"] = float(decode_endpoint_coupling)

        return qec_stage_queue_completion_s(
            rounds=max(1, int(rounds)),
            cycle_s=self._qec_effective_cycle_s(job),
            readout_s=readout,
            syndrome_tx_s=syndrome_tx,
            decode_s=decode,
            feedback_tx_s=feedback_tx,
            apply_s=apply,
            ctrl_capacity=int(capacities["ctrl_capacity"]),
            syndrome_link_capacity=int(capacities["syndrome_link_capacity"]),
            decode_capacity=int(capacities["decode_capacity"]),
            feedback_link_capacity=int(capacities["feedback_link_capacity"]),
            backlog_limit=int(self.qec_cfg.backlog_limit),
            couple_decode_endpoint=(
                float(capacities["decode_endpoint_coupling"]) > 0.0
                and (syndrome_tx + feedback_tx) > 0.0
            ),
            decode_endpoint_coupling=float(capacities["decode_endpoint_coupling"]),
        )

    def _qec_fluid_stage_rho(self, task: Task) -> float:
        if not self._qec_is_fluid():
            return 0.0
        stage = task.stage
        base = self._base_node_name(task.device)
        decode_base = self._base_node_name(self.qec_cfg.decode_device)
        if stage == "DQC":
            return max(
                self.qec_fluid_rho.get("ctrl", 0.0),
                self.qec_fluid_rho.get("decode", 0.0),
                self.qec_fluid_rho.get("syndrome_link", 0.0),
                self.qec_fluid_rho.get("feedback_link", 0.0),
            )
        if base == "DQC_CTRL":
            return max(
                self.qec_fluid_rho.get("ctrl", 0.0),
                self.qec_fluid_rho.get("syndrome_link", 0.0),
                self.qec_fluid_rho.get("feedback_link", 0.0),
            )
        if base in ("CPU", "GPU") and base == decode_base:
            return max(
                self.qec_fluid_rho.get("decode", 0.0),
                self.qec_fluid_rho.get("syndrome_link", 0.0),
                self.qec_fluid_rho.get("feedback_link", 0.0),
            )
        if stage in QEC_FLUID_LINK_COMPETE_STAGES:
            return max(
                self.qec_fluid_rho.get("syndrome_link", 0.0),
                self.qec_fluid_rho.get("feedback_link", 0.0),
            )
        return 0.0

    def _qec_fluid_prepare_task_start(self, task: Task) -> None:
        if not self._qec_is_fluid():
            return
        nominal = float(task.info.get("nominal_duration_s", task.duration_s))
        task.info["nominal_duration_s"] = nominal
        if nominal <= 0.0:
            task.duration_s = 0.0
            return
        rho = self._qec_fluid_stage_rho(task)
        if task.stage != "DQC":
            if rho > 0.0:
                task.duration_s = nominal * self._qec_fluid_penalty(rho)
            else:
                task.duration_s = nominal
            return
        if task.job is None:
            task.duration_s = nominal
            return

        job = task.job
        rounds = int(job.meta.get("qec_total_rounds", 0))
        if rounds <= 0:
            qec_total = self._qec_execution_only_s(job) * self._dqc_exec_multiplier(job)
            ensure_qec_state(job, qec_total, self.qec_cfg)
            rounds = int(job.meta.get("qec_total_rounds", 0))
        rounds = max(1, rounds)
        rounds_eff = float(rounds)
        if self._cutting_uses_fragmented_scheduling(job):
            loops = max(1, int(job.meta.get("cutting_sched_loops_total", self._cutting_scheduler_loop_count(job))))
            rounds_eff = float(rounds) / float(loops)
        qec_total_exec = float(job.meta.get("qec_exec_total_s", 0.0))
        if qec_total_exec <= 0.0:
            qec_total_exec = self._qec_execution_only_s(job) * self._dqc_exec_multiplier(job)
            job.meta["qec_exec_total_s"] = qec_total_exec

        demands = self._qec_fluid_round_demands(job)
        cycle_s = self._qec_effective_cycle_s(job)
        warm_extra = 0.0
        if str(self.qec_cfg.decoder).startswith("neural_") and not bool(job.meta.get("qec_fluid_decode_warm", False)):
            warm_extra = max(0.0, float(self.qec_cfg.neural_model_load_s))
            job.meta["qec_fluid_decode_warm"] = True

        if qec_uses_stage_queue_fluid(self.qec_cfg):
            stage_rounds = max(1, int(math.ceil(rounds_eff)))
            completion_s = self._qec_fluid_stage_queue_completion_s(job, stage_rounds)
            completion_uncoupled_s = self._qec_fluid_stage_queue_completion_s(
                job,
                stage_rounds,
                decode_endpoint_coupling=0.0,
            )
            decode_base = self._base_node_name(self.qec_cfg.decode_device)
            backpressure_weight = qec_stage_queue_downstream_backpressure_weight(
                decode_base,
                decode_capacity=float(self._qec_fluid_capacity("decode")),
            )
            extra = max(0.0, completion_s - qec_total_exec) + warm_extra
            effective_s = qec_stage_queue_effective_duration_s(
                nominal_s=nominal,
                protected_s=qec_total_exec,
                completion_s=completion_s,
                rounds=rounds_eff,
                ctrl_s=demands["ctrl"],
                decode_s=demands["decode"],
                syndrome_link_s=demands["syndrome_link"],
                feedback_link_s=demands["feedback_link"],
                downstream_backpressure_s=max(0.0, completion_s - completion_uncoupled_s),
                downstream_backpressure_weight=backpressure_weight,
            )
            qec_service_s = rounds_eff * (
                demands["ctrl"]
                + demands["decode"]
                + demands["syndrome_link"]
                + demands["feedback_link"]
            )
            retention_s = 0.0
            if qec_uses_chunked_stage_queue_fluid(self.qec_cfg):
                dqc_names = self._group_names("DQC")
                dqc_capacity = float(max(1, len(dqc_names)))
                dqc_queue_pressure = float(self.queue_plus_running("DQC")) / dqc_capacity
                dqc_queue_density = (
                    sum(float(self.queue_area.get(name, 0.0)) for name in dqc_names)
                    / max(1e-12, float(self.now))
                    / dqc_capacity
                    if self.now > 0.0
                    else 0.0
                )
                workload_classes = {
                    str(getattr(job, "workload", "") or "")
                    for job in self.jobs
                    if str(getattr(job, "workload", "") or "")
                }
                population_baseline = float(max(1, len(workload_classes)))
                dqc_population_pressure = float(max(1, len(self.jobs))) / max(
                    dqc_capacity,
                    population_baseline,
                )
                retention_s = qec_stage_queue_retention_s(
                    rounds=rounds_eff,
                    qec_service_s=qec_service_s,
                    protected_s=qec_total_exec,
                    completion_s=completion_s,
                    active_dqc=self._qec_fluid_active_dqc + 1,
                    dqc_queue_pressure=dqc_queue_pressure,
                    dqc_queue_density=dqc_queue_density,
                    dqc_population_pressure=dqc_population_pressure,
                    retention_variant=qec_stage_queue_retention_variant(self.qec_cfg),
                )
                if qec_uses_auto_stage_queue_fluid(self.qec_cfg):
                    retention_s += qec_stage_queue_light_single_shared_tail_s(
                        decode_resource_base=decode_base,
                        decode_s=rounds_eff * demands["decode"],
                        syndrome_link_s=rounds_eff * demands["syndrome_link"],
                        feedback_link_s=rounds_eff * demands["feedback_link"],
                        dqc_population_pressure=dqc_population_pressure,
                    )
                    retention_s += qec_stage_queue_heavy_shared_tail_s(
                        decode_resource_base=decode_base,
                        qec_service_s=qec_service_s,
                        decode_s=rounds_eff * demands["decode"],
                        syndrome_link_s=rounds_eff * demands["syndrome_link"],
                        feedback_link_s=rounds_eff * demands["feedback_link"],
                        dqc_population_pressure=dqc_population_pressure,
                    )
            task.duration_s = effective_s + warm_extra + retention_s

            self.qec_fluid_stall_overhead_s += extra + retention_s
            self.qec_fluid_rounds_total += rounds_eff
            rate_hz = rounds_eff / max(1e-12, qec_total_exec)
            for key, val in demands.items():
                self.qec_fluid_service_equiv_s[key] = self.qec_fluid_service_equiv_s.get(key, 0.0) + (rounds_eff * val)
                cap = self._qec_fluid_capacity(key)
                rho = (val * rate_hz / cap) if cap > 0.0 else 0.0
                rho = max(0.0, min(rho, float(self.qec_cfg.fluid_max_rho)))
                self.qec_fluid_rho[key] = rho
                self.qec_fluid_rho_peak[key] = max(self.qec_fluid_rho_peak.get(key, 0.0), rho)
            if warm_extra > 0.0:
                self.qec_fluid_service_equiv_s["decode"] = self.qec_fluid_service_equiv_s.get("decode", 0.0) + warm_extra
            self._qec_fluid_active_dqc += 1
            self._qec_fluid_active_dqc_peak = max(self._qec_fluid_active_dqc_peak, self._qec_fluid_active_dqc)
            return

        if not qec_uses_dynamic_fluid(self.qec_cfg) and not self._qec_fluid_precomputed_ready:
            ref_rate_hz = float(self.qec_cfg.fluid_reference_active_dqc) / cycle_s
            for key in self.qec_fluid_rho:
                cap = self._qec_fluid_capacity(key)
                rho_ref = (demands.get(key, 0.0) * ref_rate_hz / cap) if cap > 0.0 else 0.0
                rho_ref = max(0.0, min(rho_ref, float(self.qec_cfg.fluid_max_rho)))
                self.qec_fluid_rho[key] = rho_ref
                self.qec_fluid_rho_peak[key] = max(self.qec_fluid_rho_peak.get(key, 0.0), rho_ref)
            self._qec_fluid_precomputed_ready = True
            rho = self._qec_fluid_stage_rho(task)

        per_round_critical = (
            demands["ctrl"] + demands["decode"] + demands["syndrome_link"] + demands["feedback_link"]
        ) * self._qec_fluid_penalty(rho)
        stall_per_round = max(0.0, per_round_critical - cycle_s)
        extra = rounds_eff * stall_per_round
        task.duration_s = nominal + extra + warm_extra

        self.qec_fluid_stall_overhead_s += extra + warm_extra
        self.qec_fluid_rounds_total += rounds_eff
        for key, val in demands.items():
            self.qec_fluid_service_equiv_s[key] = self.qec_fluid_service_equiv_s.get(key, 0.0) + (rounds_eff * val)
        if warm_extra > 0.0:
            self.qec_fluid_service_equiv_s["decode"] = self.qec_fluid_service_equiv_s.get("decode", 0.0) + warm_extra

        if qec_uses_dynamic_fluid(self.qec_cfg):
            rate_hz = rounds_eff / max(1e-12, qec_total_exec)
            contrib = {k: demands[k] * rate_hz for k in demands}
            task.info["qec_fluid_rate_contrib"] = contrib
            for key, val in contrib.items():
                self._qec_fluid_rate_sum[key] = self._qec_fluid_rate_sum.get(key, 0.0) + val
            self._qec_fluid_active_dqc += 1
            self._qec_fluid_active_dqc_peak = max(self._qec_fluid_active_dqc_peak, self._qec_fluid_active_dqc)
            self._qec_fluid_refresh_rho()
        else:
            self._qec_fluid_active_dqc += 1
            self._qec_fluid_active_dqc_peak = max(self._qec_fluid_active_dqc_peak, self._qec_fluid_active_dqc)

    def _qec_fluid_on_dqc_finish(self, task: Task) -> None:
        if not self._qec_is_fluid():
            return
        if task.stage != "DQC":
            return
        self._qec_fluid_active_dqc = max(0, self._qec_fluid_active_dqc - 1)
        if not qec_uses_dynamic_fluid(self.qec_cfg):
            return
        contrib = task.info.get("qec_fluid_rate_contrib", {})
        if isinstance(contrib, dict):
            for key, val in contrib.items():
                self._qec_fluid_rate_sum[key] = max(0.0, self._qec_fluid_rate_sum.get(key, 0.0) - float(val))
        self._qec_fluid_refresh_rho()

    def node_workload(self, node: Node) -> float:
        total = 0.0
        for name in self._group_names(node):
            r = self.resources[name]
            wq = sum(t.duration_s for t in r.queue)
            if r.devices_in_use <= 0:
                total += wq
                continue
            avg = (wq / len(r.queue)) if r.queue else 0.0
            total += wq + r.devices_in_use * avg
        return total

    def oldest_wait_s(self, node: Node) -> float:
        oldest: Optional[float] = None
        for name in self._group_names(node):
            r = self.resources[name]
            if not r.queue:
                continue
            candidate = min(t.enqueued_at for t in r.queue)
            oldest = candidate if oldest is None else min(oldest, candidate)
        if oldest is None:
            return 0.0
        return self.now - oldest

    def _oldest_wait_for_resource(self, res: Resource) -> float:
        if not res.queue:
            return 0.0
        oldest = min(t.enqueued_at for t in res.queue)
        return self.now - oldest

    def _base_node_name(self, name: str) -> str:
        for base in _BASE_NODES:
            if name == base or name.startswith(f"{base}_"):
                return base
        return name

    def _group_names(self, node: Node) -> List[str]:
        if node in self.node_groups:
            return list(self.node_groups[node])
        if node in self.resources:
            return [node]
        base = self._base_node_name(node)
        return list(self.node_groups.get(base, []))

    def group_resources(self, base: str) -> List[Resource]:
        return [self.resources[name] for name in self._group_names(base)]

    def _job_pipeline(self, job: JobSpec) -> tuple[Stage, ...]:
        return job.pipeline if job.pipeline is not None else STAGES

    def _stage_at(self, job: JobSpec, idx: int) -> Stage:
        pipeline = self._job_pipeline(job)
        if idx < 0 or idx >= len(pipeline):
            raise IndexError(f"Stage index {idx} out of bounds for job {job.job_id}")
        return pipeline[idx]

    def _next_stage_idx(self, job: JobSpec, idx: int) -> Optional[int]:
        pipeline = self._job_pipeline(job)
        if idx + 1 >= len(pipeline):
            return None
        return idx + 1

    def _next_non_dqc_idx(self, job: JobSpec, idx: int) -> Optional[int]:
        pipeline = self._job_pipeline(job)
        for j in range(idx + 1, len(pipeline)):
            if pipeline[j] not in (
                "TRANSFORM",
                "SEND_DQC",
                "DQC_CTRL_STAGE",
                "DQC",
                "DQC_CTRL_READOUT",
                "RECV_DQC",
            ):
                return j
        return None

    def _next_non_tx_idx(self, job: JobSpec, idx: int) -> Optional[int]:
        pipeline = self._job_pipeline(job)
        for j in range(idx + 1, len(pipeline)):
            if pipeline[j] not in TX_STAGES:
                return j
        return None

    def _predict_compilation_needed(self, job: JobSpec) -> bool:
        if not self.compilation_cfg.enabled:
            return False
        meta = job.meta
        compiled_send_count = int(meta.get("compilation_compiled_send_count", 0))
        send_count = int(meta.get("dqc_send_count", 0))
        if self.compilation_cfg.per_dqc:
            return compiled_send_count <= send_count
        return compiled_send_count <= 0

    def _predict_cutting_pre_needed(self, job: JobSpec) -> bool:
        if not self.cutting_cfg.enabled:
            return False
        if self.cutting_cfg.precompute_once:
            return not bool(job.meta.get("cutting_prepared", False))
        return True

    def _predict_qem_pre_needed(self, job: JobSpec) -> bool:
        if not self.qem_cfg.enabled:
            return False
        if self.qem_cfg.calibrate_once:
            return not bool(job.meta.get("qem_calibrated", False))
        return True

    def _predict_first_pre_dqc_stage(self, job: JobSpec) -> Optional[Stage]:
        if self._predict_compilation_needed(job):
            return "COMPILATION_ANALYZE"
        if self._predict_cutting_pre_needed(job):
            return "CUT_SELECT"
        if self._predict_qem_pre_needed(job):
            return "QEM_CALIBRATE"
        return None

    def _predict_first_post_dqc_stage(self) -> Optional[Stage]:
        if self.qem_cfg.enabled:
            return "QEM_APPLY"
        if self.cutting_cfg.enabled:
            return "CUT_RECONSTRUCT"
        return None

    def _predict_next_non_tx_from_pipeline_idx(self, job: JobSpec, idx: int) -> Optional[Stage]:
        pipeline = self._job_pipeline(job)
        for j in range(idx + 1, len(pipeline)):
            st = pipeline[j]
            if st == "SEND_DQC":
                pre = self._predict_first_pre_dqc_stage(job)
                if pre is not None:
                    return pre
                continue
            if st == "RECV_DQC":
                post = self._predict_first_post_dqc_stage()
                if post is not None:
                    return post
                continue
            if st in TX_STAGES:
                continue
            return st
        return None

    def _predict_next_non_tx_stage(self, task: Task) -> Optional[Stage]:
        job = task.job
        if job is None:
            return None

        if task.stage in QEC_STAGES:
            if task.stage == "QEC_CTRL_APPLY":
                pending = int(job.meta.get("qec_pending", 0))
                if job.meta.get("qec_wait_round", False):
                    if self.qec_cfg.mode == "blocking":
                        if pending <= 1:
                            return "DQC"
                    else:
                        if pending <= (self.qec_cfg.backlog_limit + 1):
                            return "DQC"
                if job.meta.get("qec_wait_final", False) and pending <= 1:
                    if task.pipeline_idx is None:
                        return None
                    return self._predict_next_non_tx_from_pipeline_idx(job, task.pipeline_idx)
                return "QEC_READOUT"
            next_stage = qec_next_stage(task.stage)
            if next_stage is None:
                if job.meta.get("qec_rounds_done", 0) < job.meta.get("qec_total_rounds", 0):
                    return "DQC"
                if task.pipeline_idx is None:
                    return None
                return self._predict_next_non_tx_from_pipeline_idx(job, task.pipeline_idx)
            while next_stage in TX_STAGES:
                next_stage = qec_next_stage(next_stage)
                if next_stage is None:
                    return None
            return next_stage

        if task.stage == "COMPILATION_ANALYZE":
            return "COMPILATION_ROUTE"
        if task.stage == "COMPILATION_ROUTE":
            return "DQC_CTRL_STAGE"
        if task.stage == "COMPILATION_IR_TX":
            return "DQC_CTRL_STAGE"

        if task.stage == "CUT_SELECT":
            return "CUT_PREPARE"
        if task.stage == "CUT_METADATA_TX":
            return "CUT_PREPARE"
        if task.stage == "CUT_PREPARE":
            return "DQC_CTRL_STAGE"

        if task.stage == "QEM_CALIBRATE":
            return "DQC_CTRL_STAGE"
        if task.stage == "QEM_CALIB_TX":
            return "DQC_CTRL_STAGE"

        if task.stage == "QEM_APPLY":
            if self.cutting_cfg.enabled:
                return "CUT_RECONSTRUCT"
            if task.pipeline_idx is None:
                return None
            return self._predict_next_non_tx_from_pipeline_idx(job, task.pipeline_idx)

        if task.stage == "CUT_RESULT_TX":
            return "CUT_RECONSTRUCT"
        if task.stage == "CUT_RECONSTRUCT":
            if task.pipeline_idx is None:
                return None
            return self._predict_next_non_tx_from_pipeline_idx(job, task.pipeline_idx)

        if task.pipeline_idx is None:
            raise ValueError(f"Task missing pipeline_idx for job {job.job_id}")
        if task.stage == "RECV_DQC":
            post = self._predict_first_post_dqc_stage()
            if post is not None:
                return post
        return self._predict_next_non_tx_from_pipeline_idx(job, task.pipeline_idx)

    def stage_next_node(self, task: Task) -> Optional[Node]:
        if task.job is None:
            return None
        next_stage = self._predict_next_non_tx_stage(task)
        if next_stage is None:
            return None
        return self._stage_node_from_stage(next_stage, task.job)

    def _stage_node_from_stage(self, stage: Stage, job: JobSpec) -> Optional[Node]:
        if stage in ("COMPILATION_ANALYZE", "COMPILATION_ROUTE"):
            return self.compilation_cfg.compile_device
        if stage == "CUT_SELECT":
            return self.cutting_cfg.optimizer_device
        if stage == "CUT_PREPARE":
            return "DQC_CTRL"
        if stage == "CUT_RECONSTRUCT":
            return self.cutting_cfg.reconstruction_device
        if stage == "QEM_CALIBRATE":
            return self.qem_cfg.calibration_device
        if stage == "QEM_APPLY":
            return self.qem_cfg.apply_device
        if stage == "QEC_DECODE":
            return self.qec_cfg.decode_device
        if stage == "QEC_CTRL_APPLY":
            return "DQC_CTRL"
        return stage_to_base(
            stage,
            job,
            choose_classical=lambda j, st: self.policy.choose_device_for_classical(j, st, self),
            decode_device=self.qec_cfg.decode_device,
        )

    def commit_qa_batch(self, tasks: List[Task]) -> None:
        if not tasks:
            return
        device = tasks[0].device if tasks[0].device in self.resources else "QA_CTRL"
        qa_res = self.resources[device]
        if any(t.stage == "QA_BATCH" for t in qa_res.queue):
            return
        tasks = [t for t in tasks if t.stage == "QA_CTRL_PROGRAM" and t.device == device]
        if len(tasks) <= 1:
            return
        sel = set(id(t) for t in tasks)
        qa_res.queue = [t for t in qa_res.queue if id(t) not in sel]
        dur_s = self.qa_model.program_time_s()
        batch_jobs = [
            {"job": t.job, "pipeline_idx": t.pipeline_idx, "enqueued_at": t.enqueued_at}
            for t in tasks
            if t.job is not None
        ]
        qa_res.queue.insert(0, Task(
            job=None,
            stage="QA_BATCH",
            device=device,
            duration_s=dur_s,
            enqueued_at=self.now,
            mem_gb=0.0,
            qubits=0,
            info={"jobs": batch_jobs},
        ))

    def cap_dqc_tasks(self, tasks: List[Task], cfg: TimeoutBatchCfg | GMPCfg) -> List[Task]:
        out: List[Task] = []
        total_exec = 0
        total_pred = 0.0
        for t in tasks:
            j = t.job
            if j is None:
                continue
            n_exec = j.dqc_num_circuits * j.dqc_shots
            per_circuit_us, per_shot_us = self.dqc_model.overheads_us(j)
            pred = self.dqc_model.exec_time_s(
                j.dqc_num_circuits,
                j.dqc_shots,
                self._job_circuit_len_us(j),
                per_circuit_overhead_us=per_circuit_us,
                per_shot_overhead_us=per_shot_us,
            )
            if total_exec + n_exec > cfg.dqc_max_total_exec:
                break
            if cfg.dqc_max_batch_pred_time_s is not None and (total_pred + pred) > cfg.dqc_max_batch_pred_time_s:
                break
            out.append(t)
            total_exec += n_exec
            total_pred += pred
        return out

    def commit_dqc_batch(self, tasks: List[Task]) -> None:
        if not tasks:
            return
        device = tasks[0].device if tasks[0].device in self.resources else "DQC_CTRL"
        dqc_res = self.resources[device]
        if any(t.stage == "DQC_BATCH" for t in dqc_res.queue):
            return
        tasks = [t for t in tasks if t.stage == "DQC_CTRL_STAGE" and t.device == device]
        if len(tasks) <= 1:
            return
        sel = set(id(t) for t in tasks)
        dqc_res.queue = [t for t in dqc_res.queue if id(t) not in sel]

        total_s = self.dqc_model.subjob_overhead_s
        batch_jobs = [
            {"job": t.job, "pipeline_idx": t.pipeline_idx, "enqueued_at": t.enqueued_at}
            for t in tasks
            if t.job is not None
        ]

        dqc_res.queue.insert(0, Task(
            job=None,
            stage="DQC_BATCH",
            device=device,
            duration_s=total_s,
            enqueued_at=self.now,
            mem_gb=0.0,
            qubits=0,
            info={"jobs": batch_jobs},
        ))

    def schedule_job_arrival(self, job: JobSpec) -> None:
        self._validate_payloads(job)
        self._reset_job_runtime_meta(job)
        self.jobs_by_id[job.job_id] = job
        self._seq += 1
        heapq.heappush(self._evq, Event(job.arrive_time_s, self._seq, "JOB_ARRIVE", job))

    def _schedule_task_done(self, task: Task) -> None:
        self._seq += 1
        heapq.heappush(self._evq, Event(self.now + task.duration_s, self._seq, "TASK_DONE", task))

    def _advance_time(self, t: float) -> None:
        dt = t - self.now
        if dt > 0:
            for dev, res in self.resources.items():
                self.queue_area[dev] += len(res.queue) * dt
            for base, names in self.node_groups.items():
                if any(self.resources[name].devices_in_use > 0 for name in names):
                    self.busy_wall_by_base[base] = self.busy_wall_by_base.get(base, 0.0) + dt
        self.now = t

    def _enqueue_task(self, task: Task) -> None:
        if "nominal_duration_s" not in task.info:
            task.info["nominal_duration_s"] = float(task.duration_s)
        self.policy.on_enqueue(task, self)
        self.resources[task.device].queue.append(task)

    def _task_requirements(self, job: JobSpec, stage: Stage, device: Device) -> tuple[float, int]:
        base = self._base_node_name(device)
        payload_bytes = self._payload_bytes_for_stage(job, stage)
        if payload_bytes > 0:
            payload_mem_gb = float(payload_bytes) / 1_000_000_000.0
            if base not in ("QA", "DQC"):
                return payload_mem_gb, 0
        if stage in ("PRE", "MID", "TRANSFORM", "POST"):
            return job.classical_mem_gb, 0
        if stage in COMPILATION_STAGES or stage in CUTTING_STAGES or stage in QEM_STAGES:
            if base in ("CPU", "GPU"):
                return job.classical_mem_gb, 0
            return 0.0, 0
        if stage == "QEC_DECODE" and base in ("CPU", "GPU"):
            return job.classical_mem_gb, 0
        if stage == "QA":
            return 0.0, job.qa_logical_qubits
        if stage == "DQC":
            if self._cutting_uses_fragmented_scheduling(job):
                return 0.0, cutting_fragment_qubits(job, self.cutting_cfg)
            return 0.0, job.dqc_logical_qubits
        return 0.0, 0

    def _payload_bytes_for_stage(self, job: JobSpec, stage: Stage) -> int:
        if stage == "SEND_QA":
            return max(0, int(job.qa_in_bytes))
        if stage == "RECV_QA":
            return max(0, int(self.control_runtime_model.qa_result_bytes(job.qa_out_bytes)))
        if stage == "SEND_DQC":
            return max(0, int(job.dqc_in_bytes))
        if stage == "RECV_DQC":
            return max(0, int(self.control_runtime_model.dqc_result_bytes(job.dqc_out_bytes)))
        if stage in COMPILATION_STAGES:
            return max(0, int(compilation_payload_bytes(job, self.compilation_cfg, stage)))
        if stage in CUTTING_STAGES:
            return max(0, int(cutting_payload_bytes(job, self.cutting_cfg, stage)))
        if stage in QEM_STAGES:
            return max(0, int(qem_payload_bytes(job, self.qem_cfg, stage)))
        if stage == "QEC_SYNDROME_TX":
            return max(0, int(qec_syndrome_bytes(job, self.qec_cfg)))
        if stage == "QEC_FEEDBACK_TX":
            return max(0, int(qec_feedback_bytes(job, self.qec_cfg)))
        return 0

    def _task_fits(self, res: Resource, task: Task) -> bool:
        base = self._base_node_name(res.name)
        if base == "DQC" and self._uses_dqc_backend_reservation(task):
            return self._can_start_dqc_with_backend_mode(res, task)
        return res.can_start(task, base)

    def _capacity_units(self, task: Task, base: str) -> float:
        if base in ("CPU", "GPU"):
            res = self.resources.get(task.device)
            if res is not None:
                return res.effective_mem_gb(task)
            return task.mem_gb
        if base in ("QA", "DQC"):
            return float(task.qubits)
        if task.mem_gb > 0.0:
            res = self.resources.get(task.device)
            if res is not None:
                return res.effective_mem_gb(task)
            return task.mem_gb
        return 1.0

    def _resource_load(self, res: Resource, base: str) -> float:
        if base in ("QA", "DQC"):
            return float(res.qubits_in_use)
        return float(res.devices_in_use)

    def _dispatch_all(self) -> None:
        progressed = True
        while progressed:
            progressed = False
            self.policy.maybe_form_batches(self)

            for dev, res in self.resources.items():
                while res.queue:
                    eligible = [t for t in res.queue if self._task_fits(res, t)]
                    if not eligible:
                        break
                    proxy = SimpleNamespace(name=res.name, queue=eligible)
                    task = self.policy.pick_next_task(proxy, self.now, self)
                    if task is None:
                        break
                    try:
                        res.queue.remove(task)
                    except ValueError:
                        break
                    if task.device != dev:
                        task.device = dev
                    base = self._base_node_name(dev)
                    self._qec_fluid_prepare_task_start(task)
                    if task.stage in ("QA_BATCH", "DQC_BATCH"):
                        self.batch_counts[task.stage] = self.batch_counts.get(task.stage, 0) + 1
                        batch_jobs = task.info.get("jobs", []) if task.info else []
                        for entry in batch_jobs:
                            if not isinstance(entry, dict):
                                continue
                            job = entry.get("job")
                            enq = entry.get("enqueued_at", task.enqueued_at)
                            wait_s = self.now - float(enq)
                            self.stage_waits.setdefault(task.stage, []).append(wait_s)
                            self.stage_wait_time[task.stage] = (
                                self.stage_wait_time.get(task.stage, 0.0) + wait_s
                            )
                            self.wait_time_by_base[base] = (
                                self.wait_time_by_base.get(base, 0.0) + wait_s
                            )
                            if job is None:
                                continue
                            logical_jid = int(entry.get("logical_parent_job_id", job.job_id))
                            self.job_task_log.setdefault(logical_jid, []).append(
                                {
                                    "stage": task.stage,
                                    "device": dev,
                                    "base": base,
                                    "start_s": self.now,
                                    "end_s": self.now + task.duration_s,
                                    "duration_s": task.duration_s,
                                    "wait_s": wait_s,
                                    **(
                                        {"grounding": copy.deepcopy(task.info["grounding"])}
                                        if isinstance(task.info, dict) and "grounding" in task.info
                                        else {}
                                    ),
                                }
                            )
                    else:
                        wait_s = self.now - task.enqueued_at
                        self.stage_waits.setdefault(task.stage, []).append(wait_s)
                        self.stage_wait_time[task.stage] = (
                            self.stage_wait_time.get(task.stage, 0.0) + wait_s
                        )
                        self.wait_time_by_base[base] = (
                            self.wait_time_by_base.get(base, 0.0) + wait_s
                        )
                        if task.job is not None:
                            logical_jid = int(task.info.get("logical_parent_job_id", task.job.job_id))
                            self.job_task_log.setdefault(logical_jid, []).append(
                                {
                                    "stage": task.stage,
                                    "device": dev,
                                    "base": base,
                                    "start_s": self.now,
                                    "end_s": self.now + task.duration_s,
                                    "duration_s": task.duration_s,
                                    "wait_s": wait_s,
                                    **(
                                        {"grounding": copy.deepcopy(task.info["grounding"])}
                                        if isinstance(task.info, dict) and "grounding" in task.info
                                        else {}
                                    ),
                                }
                            )

                    self.stage_service_time[task.stage] = (
                        self.stage_service_time.get(task.stage, 0.0) + task.duration_s
                    )
                    self.service_time_by_base[base] = (
                        self.service_time_by_base.get(base, 0.0) + task.duration_s
                    )
                    if base == "DQC" and self._uses_dqc_backend_reservation(task):
                        self._reserve_dqc_region(task)
                    self._on_task_start(task)
                    res.devices_in_use += 1
                    if base in ("QA", "DQC"):
                        if not (base == "DQC" and self._uses_dqc_backend_reservation(task)):
                            res.qubits_in_use += task.qubits
                    else:
                        res.memory_in_use_gb += res.effective_mem_gb(task)
                    self.device_busy[dev] += task.duration_s * self._capacity_units(task, base)
                    self._schedule_task_done(task)
                    progressed = True

    def _finish_task(self, task: Task) -> None:
        self._on_task_finish(task)
        self._qec_fluid_on_dqc_finish(task)
        r = self.resources[task.device]
        base = self._base_node_name(task.device)
        r.devices_in_use -= 1
        if base in ("QA", "DQC"):
            if not (base == "DQC" and self._uses_dqc_backend_reservation(task)):
                r.qubits_in_use -= task.qubits
        else:
            r.memory_in_use_gb -= r.effective_mem_gb(task)
        if r.devices_in_use < 0:
            raise RuntimeError("Resource underflow")
        if r.memory_in_use_gb < -1e-9 or r.qubits_in_use < 0:
            raise RuntimeError("Resource capacity underflow")

    def _pending_grounding_trace(self, job: JobSpec, stage: Stage) -> Dict[str, Any]:
        traces = job.meta.setdefault("_grounding_pending_traces", {})
        stage_traces = traces.setdefault(stage, [])
        if stage_traces:
            return stage_traces[-1]
        trace: Dict[str, Any] = {}
        stage_traces.append(trace)
        return trace

    def _pop_grounding_trace(self, job: JobSpec, stage: Stage) -> Dict[str, Any]:
        traces = job.meta.get("_grounding_pending_traces", {})
        stage_traces = traces.get(stage, []) if isinstance(traces, dict) else []
        if not stage_traces:
            return {}
        trace = stage_traces.pop(0)
        if not stage_traces and isinstance(traces, dict):
            traces.pop(stage, None)
        if isinstance(traces, dict) and not traces:
            job.meta.pop("_grounding_pending_traces", None)
        return dict(trace)

    def _task_info(self, job: JobSpec, stage: Stage) -> Dict[str, Any]:
        info: Dict[str, Any] = {}
        if "logical_parent_job_id" in job.meta:
            info["logical_parent_job_id"] = int(job.meta["logical_parent_job_id"])
        grounding_trace = self._pop_grounding_trace(job, stage)
        if grounding_trace:
            info["grounding"] = grounding_trace
        return info

    def _stage_device_and_duration(
        self,
        job: JobSpec,
        stage: Stage,
        *,
        record_grounding_trace: bool = True,
    ) -> tuple[Device, float]:
        def adjust_link_time(
            link_job: JobSpec,
            link_stage: Stage,
            src: Device,
            dst: Device,
            payload: int,
            base_s: float,
        ) -> float:
            final_s, link_trace = self.grounding.apply_link(
                job=link_job,
                stage=link_stage,
                src=src,
                dst=dst,
                payload_bytes=payload,
                base_transfer_s=base_s,
                now_s=self.now,
            )
            if record_grounding_trace and link_trace:
                trace = self._pending_grounding_trace(link_job, link_stage)
                trace["link"] = link_trace
            return final_s

        dev, dur = resolve_stage_device_and_duration(
            job=job,
            stage=stage,
            host_model=self.host_model,
            choose_classical=lambda j, st: self.policy.choose_device_for_classical(j, st, self),
            pick_host_node=self._pick_host_node,
            get_ctrl_node=self._get_ctrl_node,
            get_qpu_node=self._get_qpu_node,
            base_node_name=self._base_node_name,
            edge_time_s=self.graph.edge_time_s,
            circuit_len_us=self._job_circuit_len_us,
            classical_model=self.classical_model,
            stage_model=self.stage_model,
            qa_model=self.qa_model,
            dqc_model=self.dqc_model,
            control_runtime=self.control_runtime_model,
            qec_cfg=self.qec_cfg,
            compilation_cfg=self.compilation_cfg,
            cutting_cfg=self.cutting_cfg,
            qem_cfg=self.qem_cfg,
            track_payload=self._track_payload,
            prepare_dqc_exec=self._prepare_dqc_exec,
            prepare_qec_round_exec=self._prepare_qec_round_exec,
            adjust_link_time=adjust_link_time,
        )
        final_dur, stage_trace = self.grounding.apply_stage(
            job=job,
            stage=stage,
            resource=dev,
            base_duration_s=dur,
            now_s=self.now,
        )
        if record_grounding_trace and stage_trace:
            trace = self._pending_grounding_trace(job, stage)
            trace.update(stage_trace)
        return dev, final_dur

    def _dqc_exec_multiplier(self, job: JobSpec) -> float:
        mult = 1.0
        if self.cutting_cfg.enabled and not bool(job.meta.get("cutting_child_job", False)):
            ensure_cutting_state(job, self.cutting_cfg)
            mult *= cutting_exec_multiplier(job, self.cutting_cfg)
        if self.qem_cfg.enabled:
            ensure_qem_state(job, self.qem_cfg)
            mult *= qem_exec_multiplier(self.qem_cfg)
        return max(1.0, mult)

    def _qec_execution_only_s(self, job: JobSpec) -> float:
        # QEC cycles should be tied to active circuit execution only.
        # Exclude subjob/setup overheads and repetition delays.
        circuit_len_us = max(0.0, self._job_circuit_len_us(job))
        n_exec = max(1, int(job.dqc_num_circuits)) * max(1, int(job.dqc_shots))
        base = n_exec * circuit_len_us * 1e-6
        return base * max(0.0, float(job.meta.get("dqc_exec_scale", 1.0)))

    def _prepare_dqc_exec(self, job: JobSpec, total_exec_s: float) -> Optional[float]:
        effective_total = total_exec_s * max(0.0, float(job.meta.get("dqc_exec_scale", 1.0))) * self._dqc_exec_multiplier(job)
        if self._cutting_uses_fragmented_scheduling(job) and not self._qec_is_full_stage():
            loops = max(
                1,
                int(
                    job.meta.get(
                        "cutting_sched_loops_total",
                        self._cutting_scheduler_loop_count(job),
                    )
                ),
            )
            effective_total = effective_total / float(loops)
        if self._qec_is_full_stage():
            seg_id = int(job.meta.get("dqc_segment_id", 0))
            if int(job.meta.get("qec_segment_id", -1)) != seg_id or "qec_total_rounds" not in job.meta:
                qec_total = self._qec_execution_only_s(job) * self._dqc_exec_multiplier(job)
                ensure_qec_state(job, qec_total, self.qec_cfg)
                job.meta["qec_exec_total_s"] = qec_total
                job.meta["qec_segment_id"] = seg_id
            return job.meta["qec_round_exec_s"]
        if self._qec_is_fluid():
            seg_id = int(job.meta.get("dqc_segment_id", 0))
            if int(job.meta.get("qec_segment_id", -1)) != seg_id or "qec_total_rounds" not in job.meta:
                qec_total = self._qec_execution_only_s(job) * self._dqc_exec_multiplier(job)
                ensure_qec_state(job, qec_total, self.qec_cfg)
                job.meta["qec_exec_total_s"] = qec_total
                job.meta["qec_segment_id"] = seg_id
            return effective_total
        return effective_total

    def _prepare_qec_round_exec(self, job: JobSpec, total_exec_s: float) -> Optional[float]:
        if not self._qec_is_full_stage():
            return None
        qec_total = self._qec_execution_only_s(job) * self._dqc_exec_multiplier(job)
        ensure_qec_state(job, qec_total, self.qec_cfg)
        job.meta["qec_exec_total_s"] = qec_total
        return job.meta["qec_round_exec_s"]

    def _enqueue_stage_at(self, job: JobSpec, pipeline_idx: int) -> None:
        stage = self._stage_at(job, pipeline_idx)
        if stage == "SEND_DQC" and self.compilation_cfg.enabled:
            note_send_dqc(job, self.compilation_cfg)
        dev, dur = self._stage_device_and_duration(job, stage)
        mem_gb, qubits = self._task_requirements(job, stage, dev)
        info = self._task_info(job, stage)
        self._enqueue_task(
            Task(
                job=job,
                stage=stage,
                device=dev,
                duration_s=dur,
                enqueued_at=self.now,
                mem_gb=mem_gb,
                qubits=qubits,
                pipeline_idx=pipeline_idx,
                info=info,
            )
        )

    def _enqueue_qec_stage(self, job: JobSpec, stage: Stage, pipeline_idx: Optional[int]) -> None:
        dev, dur = self._stage_device_and_duration(job, stage)
        mem_gb, qubits = self._task_requirements(job, stage, dev)
        info = self._task_info(job, stage)
        self._enqueue_task(
            Task(
                job=job,
                stage=stage,
                device=dev,
                duration_s=dur,
                enqueued_at=self.now,
                mem_gb=mem_gb,
                qubits=qubits,
                pipeline_idx=pipeline_idx,
                info=info,
            )
        )

    def _enqueue_compilation_stage(self, job: JobSpec, stage: Stage, pipeline_idx: Optional[int]) -> None:
        dev, dur = self._stage_device_and_duration(job, stage)
        mem_gb, qubits = self._task_requirements(job, stage, dev)
        info = self._task_info(job, stage)
        self._enqueue_task(
            Task(
                job=job,
                stage=stage,
                device=dev,
                duration_s=dur,
                enqueued_at=self.now,
                mem_gb=mem_gb,
                qubits=qubits,
                pipeline_idx=pipeline_idx,
                info=info,
            )
        )

    def _enqueue_cutting_stage(self, job: JobSpec, stage: Stage, pipeline_idx: Optional[int]) -> None:
        dev, dur = self._stage_device_and_duration(job, stage)
        mem_gb, qubits = self._task_requirements(job, stage, dev)
        info = self._task_info(job, stage)
        self._enqueue_task(
            Task(
                job=job,
                stage=stage,
                device=dev,
                duration_s=dur,
                enqueued_at=self.now,
                mem_gb=mem_gb,
                qubits=qubits,
                pipeline_idx=pipeline_idx,
                info=info,
            )
        )

    def _enqueue_qem_stage(self, job: JobSpec, stage: Stage, pipeline_idx: Optional[int]) -> None:
        dev, dur = self._stage_device_and_duration(job, stage)
        mem_gb, qubits = self._task_requirements(job, stage, dev)
        info = self._task_info(job, stage)
        self._enqueue_task(
            Task(
                job=job,
                stage=stage,
                device=dev,
                duration_s=dur,
                enqueued_at=self.now,
                mem_gb=mem_gb,
                qubits=qubits,
                pipeline_idx=pipeline_idx,
                info=info,
            )
        )

    def _maybe_enqueue_pre_dqc_subroutines(self, job: JobSpec, send_dqc_idx: int) -> bool:
        if self.compilation_cfg.enabled:
            ensure_compilation_state(job, self.compilation_cfg)
            if needs_compilation(job, self.compilation_cfg):
                start_compilation(job, self.compilation_cfg, self.rng.random())
                self._enqueue_compilation_stage(job, COMPILATION_STAGES[0], send_dqc_idx)
                return True

        if self.cutting_cfg.enabled:
            ensure_cutting_state(job, self.cutting_cfg)
            if cutting_needs_pre(job, self.cutting_cfg):
                self._enqueue_cutting_stage(job, CUT_PRE_STAGES[0], send_dqc_idx)
                return True

        if self.qem_cfg.enabled:
            ensure_qem_state(job, self.qem_cfg)
            if qem_needs_calibration(job, self.qem_cfg):
                self._enqueue_qem_stage(job, QEM_PRE_STAGES[0], send_dqc_idx)
                return True

        return False

    def _enqueue_post_dqc_subroutines(self, job: JobSpec, recv_dqc_idx: int) -> bool:
        if self.qem_cfg.enabled and bool(job.meta.get("qem_post_pending", False)):
            job.meta["qem_post_pending"] = False
            self._enqueue_qem_stage(job, QEM_POST_STAGES[0], recv_dqc_idx)
            return True
        if self.cutting_cfg.enabled and bool(job.meta.get("cutting_post_pending", False)):
            job.meta["cutting_post_pending"] = False
            self._enqueue_cutting_stage(job, CUT_POST_STAGES[0], recv_dqc_idx)
            return True
        return False

    def _job_circuit_len_us(self, job: JobSpec) -> float:
        if self.circuit_model == "depth" and job.dqc_depth is not None:
            return self.dqc_model.circuit_len_us_from_depth(job.dqc_depth)
        if self.circuit_model == "gates" and job.gate_count_1q is not None and job.gate_count_2q is not None:
            return self.dqc_model.circuit_len_us_from_gates(job.gate_count_1q, job.gate_count_2q)
        return job.dqc_circuit_len_us

    def _ops_stage_time(self, ops: Optional[float], device: Device) -> Optional[float]:
        if ops is None:
            return None
        return self.classical_model.ops_time_s(ops, device)

    def _get_qpu_node(self, job: JobSpec, base: str) -> str:
        key = "qa_node" if base == "QA" else "dqc_node"
        if key in job.meta and job.meta[key] in self.resources:
            return job.meta[key]
        choices = self._group_names(base)
        if not choices:
            return base
        def score(name: str) -> tuple[int, int]:
            res = self.resources[name]
            return (self._resource_load(res, base), len(res.queue))
        chosen = min(choices, key=score)
        job.meta[key] = chosen
        return chosen

    def _get_ctrl_node(self, job: JobSpec, base: str) -> str:
        key = "qa_ctrl_node" if base == "QA_CTRL" else "dqc_ctrl_node"
        if key in job.meta and job.meta[key] in self.resources:
            return job.meta[key]
        choices = self._group_names(base)
        if not choices:
            return base
        def score(name: str) -> tuple[int, int]:
            res = self.resources[name]
            return (self._resource_load(res, base), len(res.queue))
        chosen = min(choices, key=score)
        job.meta[key] = chosen
        return chosen

    def _best_node_for_base(self, base: str) -> str:
        choices = self._group_names(base)
        if not choices:
            return base

        def score(name: str) -> tuple[float, int, str]:
            res = self.resources[name]
            return (self._resource_workload_s(res), len(res.queue), name)

        return min(choices, key=score)

    def _resource_workload_s(self, res: Resource) -> float:
        wq = sum(float(t.duration_s) for t in res.queue)
        if res.devices_in_use <= 0:
            return wq
        avg = (wq / len(res.queue)) if res.queue else 0.0
        return wq + res.devices_in_use * avg

    def _predict_pre_dqc_delay_s(self, job: JobSpec) -> float:
        pre_stage = self._predict_first_pre_dqc_stage(job)
        if pre_stage is None:
            return 0.0
        dev, dur = self._stage_device_and_duration(job, pre_stage, record_grounding_trace=False)
        backlog = self._resource_workload_s(self.resources[dev]) if dev in self.resources else 0.0
        return backlog + max(0.0, float(dur))

    def _predict_dqc_ready_s(self, job: JobSpec) -> float:
        dqc_ctrl = self._get_ctrl_node(job, "DQC_CTRL")
        dqc_node = self._get_qpu_node(job, "DQC")
        ctrl_backlog = self._resource_workload_s(self.resources[dqc_ctrl]) if dqc_ctrl in self.resources else 0.0
        dqc_backlog = self._resource_workload_s(self.resources[dqc_node]) if dqc_node in self.resources else 0.0
        _, send_dqc = self._stage_device_and_duration(job, "SEND_DQC", record_grounding_trace=False)
        _, ctrl_stage = self._stage_device_and_duration(job, "DQC_CTRL_STAGE", record_grounding_trace=False)
        return max(0.0, self._predict_pre_dqc_delay_s(job) + send_dqc + ctrl_backlog + ctrl_stage + dqc_backlog)

    def _predict_qa_extra_finish_s(self, job: JobSpec, extra_reads: int) -> float:
        if extra_reads <= 0:
            return 0.0
        qa_ctrl = self._get_ctrl_node(job, "QA_CTRL")
        qa_node = self._get_qpu_node(job, "QA")
        host = self._pick_host_node("CPU")
        ctrl_backlog = self._resource_workload_s(self.resources[qa_ctrl]) if qa_ctrl in self.resources else 0.0
        qa_backlog = self._resource_workload_s(self.resources[qa_node]) if qa_node in self.resources else 0.0
        program_s = self.control_runtime_model.qa_ctrl_program_time_s(self.qa_model)
        qa_exec_s = self.qa_model.exec_time_s(extra_reads)
        readout_s = self.control_runtime_model.qa_ctrl_readout_time_s(self.qa_model, extra_reads)
        recv_bytes = self.control_runtime_model.qa_result_bytes(job.qa_out_bytes)
        recv_s = self.graph.edge_time_s(qa_ctrl, host, recv_bytes)
        return max(0.0, ctrl_backlog + qa_backlog + program_s + qa_exec_s + readout_s + recv_s)

    def _qa_load_shed_task_info(self, extra_reads: int) -> Dict[str, Any]:
        return {
            "qa_load_shed_revisit": True,
            "qa_extra_reads": int(extra_reads),
        }

    def _enqueue_qa_load_shed_sequence(self, job: JobSpec, pipeline_idx: int, extra_reads: int) -> None:
        if extra_reads <= 0:
            self._enqueue_after_idx(job, pipeline_idx)
            return

        qa_ctrl = self._get_ctrl_node(job, "QA_CTRL")
        info = self._qa_load_shed_task_info(extra_reads)
        self._enqueue_task(
            Task(
                job=job,
                stage="QA_CTRL_PROGRAM",
                device=qa_ctrl,
                duration_s=self.control_runtime_model.qa_ctrl_program_time_s(self.qa_model),
                enqueued_at=self.now,
                mem_gb=0.0,
                qubits=0,
                pipeline_idx=pipeline_idx,
                info=info,
            )
        )

    def _on_qa_load_shed_stage_done(self, task: Task) -> bool:
        if not bool(task.info.get("qa_load_shed_revisit", False)):
            return False
        job = task.job
        if job is None:
            return False
        extra_reads = max(0, int(task.info.get("qa_extra_reads", 0)))
        if task.pipeline_idx is None:
            raise RuntimeError(f"QA load-shed task missing pipeline_idx for job {job.job_id}")
        info = self._qa_load_shed_task_info(extra_reads)
        if task.stage == "QA_CTRL_PROGRAM":
            qa_node = self._get_qpu_node(job, "QA")
            self._enqueue_task(
                Task(
                    job=job,
                    stage="QA",
                    device=qa_node,
                    duration_s=self.qa_model.exec_time_s(extra_reads),
                    enqueued_at=self.now,
                    mem_gb=0.0,
                    qubits=job.qa_logical_qubits,
                    pipeline_idx=task.pipeline_idx,
                    info=info,
                )
            )
            return True
        if task.stage == "QA":
            qa_ctrl = self._get_ctrl_node(job, "QA_CTRL")
            self._enqueue_task(
                Task(
                    job=job,
                    stage="QA_CTRL_READOUT",
                    device=qa_ctrl,
                    duration_s=self.control_runtime_model.qa_ctrl_readout_time_s(self.qa_model, extra_reads),
                    enqueued_at=self.now,
                    mem_gb=0.0,
                    qubits=0,
                    pipeline_idx=task.pipeline_idx,
                    info=info,
                )
            )
            return True
        if task.stage == "QA_CTRL_READOUT":
            qa_ctrl = self._get_ctrl_node(job, "QA_CTRL")
            host = self._pick_host_node("CPU")
            recv_bytes = self.control_runtime_model.qa_result_bytes(job.qa_out_bytes)
            self._track_payload(job, "RECV_QA", recv_bytes)
            self._enqueue_task(
                Task(
                    job=job,
                    stage="RECV_QA",
                    device=host,
                    duration_s=self.graph.edge_time_s(qa_ctrl, host, recv_bytes),
                    enqueued_at=self.now,
                    mem_gb=0.0,
                    qubits=0,
                    pipeline_idx=task.pipeline_idx,
                    info=info,
                )
            )
            return True
        if task.stage == "RECV_QA":
            job.meta["qa_load_shed_resume"] = True
            self._enqueue_after_idx(job, task.pipeline_idx)
            return True
        return False

    def _pick_host_node(self, base: str) -> str:
        choices = self._group_names(base)
        if not choices:
            return base
        def score(name: str) -> tuple[int, int]:
            res = self.resources[name]
            return (self._resource_load(res, base), len(res.queue))
        return min(choices, key=score)

    def _quality_skip_decision(self, job: JobSpec, model: TimeToTargetQualityModel) -> QADQCRoutingDecision:
        ensure_job_quality_metadata(
            job,
            meta_key=model.meta_key,
            reference_threshold=0.90,
            reference_multiplier=4.0,
            max_relative_amplification=16.0,
            size_penalty_alpha=0.35,
        )
        if bool(model.should_skip_dqc(job, int(job.qa_shots), self.rng)):
            return QADQCRoutingDecision(action="skip", reason="quality_threshold_met")
        return QADQCRoutingDecision()

    def _load_shedding_decision(
        self,
        job: JobSpec,
        model: BacklogAwareLoadSheddingModel,
    ) -> QADQCRoutingDecision:
        if bool(job.meta.get("qa_load_shed_revisit", False)):
            return QADQCRoutingDecision()
        ensure_job_quality_metadata(
            job,
            meta_key=model.meta_key,
            reference_threshold=model.reference_threshold,
            reference_multiplier=model.reference_multiplier,
            max_relative_amplification=model.max_relative_amplification,
            size_penalty_alpha=model.size_penalty_alpha,
        )
        if (
            int(job.dqc_logical_qubits) > int(model.max_dqc_logical_qubits)
            or int(job.dqc_shots) > int(model.max_dqc_shots)
            or int(job.dqc_num_circuits) > int(model.max_dqc_circuits)
        ):
            return QADQCRoutingDecision(reason="size_gate")

        quality_model = TimeToTargetQualityModel(
            p1=0.01,
            threshold=float(model.target_confidence),
            mode="threshold",
            meta_key=model.meta_key,
        )
        current_reads = max(1, int(job.qa_shots))
        target_reads = quality_model.required_reads(job, threshold=float(model.target_confidence))
        target_reads = max(
            target_reads,
            int(round(target_reads * job_size_penalty(job, alpha=model.size_penalty_alpha))),
        )
        rel_amp = float(target_reads) / float(current_reads)
        if rel_amp > float(model.max_relative_amplification):
            return QADQCRoutingDecision(
                reason="relative_cap",
                target_reads=target_reads,
            )
        extra_reads = max(0, target_reads - current_reads)
        predicted_dqc_ready_s = self._predict_dqc_ready_s(job)
        predicted_qa_finish_s = self._predict_qa_extra_finish_s(job, extra_reads)
        if extra_reads <= 0:
            if predicted_qa_finish_s <= float(model.time_advantage_factor) * predicted_dqc_ready_s:
                return QADQCRoutingDecision(
                    action="skip",
                    reason="already_meets_target",
                    extra_reads=0,
                    target_reads=target_reads,
                    predicted_qa_finish_s=predicted_qa_finish_s,
                    predicted_dqc_ready_s=predicted_dqc_ready_s,
                )
            return QADQCRoutingDecision(
                reason="dqc_faster",
                target_reads=target_reads,
                predicted_qa_finish_s=predicted_qa_finish_s,
                predicted_dqc_ready_s=predicted_dqc_ready_s,
            )
        if predicted_qa_finish_s <= float(model.time_advantage_factor) * predicted_dqc_ready_s:
            return QADQCRoutingDecision(
                action="reroute",
                reason="qa_finishes_before_dqc",
                extra_reads=extra_reads,
                target_reads=target_reads,
                predicted_qa_finish_s=predicted_qa_finish_s,
                predicted_dqc_ready_s=predicted_dqc_ready_s,
            )
        return QADQCRoutingDecision(
            reason="dqc_faster",
            extra_reads=extra_reads,
            target_reads=target_reads,
            predicted_qa_finish_s=predicted_qa_finish_s,
            predicted_dqc_ready_s=predicted_dqc_ready_s,
        )

    def _qa_dqc_routing_decision(self, job: JobSpec) -> QADQCRoutingDecision:
        if self.quality_model is None:
            return QADQCRoutingDecision()
        if "QA" not in self._job_pipeline(job) or "DQC" not in self._job_pipeline(job):
            return QADQCRoutingDecision()
        if isinstance(self.quality_model, BacklogAwareLoadSheddingModel):
            return self._load_shedding_decision(job, self.quality_model)
        if isinstance(self.quality_model, TimeToTargetQualityModel):
            return self._quality_skip_decision(job, self.quality_model)
        if isinstance(self.quality_model, QualityModelBase):
            if bool(self.quality_model.should_skip_dqc(job, int(job.qa_shots), self.rng)):
                return QADQCRoutingDecision(action="skip", reason="quality_threshold_met")
        return QADQCRoutingDecision()

    def _on_task_done(self, task: Task) -> None:
        self._finish_task(task)

        if self._on_qa_load_shed_stage_done(task):
            return

        if task.stage == "QA_BATCH":
            if len(task.info.get("jobs", [])) <= 1:
                raise RuntimeError("QA_BATCH must include multiple jobs")
            for entry in task.info["jobs"]:
                j = entry.get("job")
                idx = entry.get("pipeline_idx")
                if j is None or idx is None:
                    continue
                self._enqueue_after_idx(j, idx)
            return
        if task.stage == "DQC_BATCH":
            if len(task.info.get("jobs", [])) <= 1:
                raise RuntimeError("DQC_BATCH must include multiple jobs")
            for entry in task.info["jobs"]:
                j = entry.get("job")
                idx = entry.get("pipeline_idx")
                if j is None or idx is None:
                    continue
                self._enqueue_after_idx(j, idx)
            return
        if task.stage in QEC_STAGES:
            self._on_qec_stage_done(task)
            return
        if task.stage in COMPILATION_STAGES:
            self._on_compilation_stage_done(task)
            return
        if task.stage in CUTTING_STAGES:
            self._on_cutting_stage_done(task)
            return
        if task.stage in QEM_STAGES:
            self._on_qem_stage_done(task)
            return

        j = task.job
        if j is None:
            raise RuntimeError("Non-batch task missing job")

        if task.stage == "DQC_CTRL_READOUT":
            if task.pipeline_idx is None:
                raise RuntimeError(f"DQC_CTRL_READOUT missing pipeline_idx for job {j.job_id}")
            if self._advance_cutting_fragment_loop(j, task.pipeline_idx):
                return
            if self._dqc_hold_until_ctrl_readout():
                self._release_dqc_region(j)

        if task.stage == "DQC" and self._qec_is_full_stage():
            self._handle_qec_after_dqc(j, task.pipeline_idx)
            return

        if task.stage == "DQC" and not self._dqc_hold_until_ctrl_readout():
            self._release_dqc_region(j)

        if task.pipeline_idx is None:
            raise RuntimeError(f"Task missing pipeline_idx for job {j.job_id}")
        self._enqueue_after_idx(j, task.pipeline_idx)

    def _on_qec_stage_done(self, task: Task) -> None:
        if not self._qec_is_full_stage():
            raise RuntimeError("QEC stage completion encountered while QEC model is not full_stage")
        j = task.job
        if j is None:
            raise RuntimeError("QEC task missing job")
        decode_base = self._base_node_name(self.qec_cfg.decode_device)
        if task.stage == "QEC_READOUT" and decode_base == "DQC_CTRL":
            self._subroutine_add_buffer_bytes("qec", qec_syndrome_bytes(j, self.qec_cfg))
        if task.stage == "QEC_SYNDROME_TX" and decode_base != "DQC_CTRL":
            self._subroutine_add_buffer_bytes("qec", qec_syndrome_bytes(j, self.qec_cfg))
        if task.stage == "QEC_DECODE":
            self._subroutine_add_buffer_bytes("qec", qec_feedback_bytes(j, self.qec_cfg))
        if task.stage == "QEC_CTRL_APPLY":
            self._on_qec_apply_done(j, task.pipeline_idx)
            return
        next_stage = qec_next_stage(task.stage)
        if next_stage is None:
            raise RuntimeError(f"Unknown QEC stage {task.stage}")
        self._enqueue_qec_stage(j, next_stage, task.pipeline_idx)

    def _on_compilation_stage_done(self, task: Task) -> None:
        j = task.job
        if j is None:
            raise RuntimeError("Compilation task missing job")
        next_stage = compilation_next_stage(task.stage)
        if next_stage is not None:
            self._enqueue_compilation_stage(j, next_stage, task.pipeline_idx)
            return
        complete_compilation(j, self.compilation_cfg)
        if task.pipeline_idx is None:
            raise RuntimeError(f"Compilation completion missing pipeline_idx for job {j.job_id}")
        if self._maybe_enqueue_pre_dqc_subroutines(j, task.pipeline_idx):
            return
        self._enqueue_stage_at(j, task.pipeline_idx)

    def _on_cutting_stage_done(self, task: Task) -> None:
        j = task.job
        if j is None:
            raise RuntimeError("Circuit-cutting task missing job")
        if task.stage in CUT_PRE_STAGES:
            next_stage = cutting_next_pre_stage(task.stage)
            if next_stage is not None:
                self._enqueue_cutting_stage(j, next_stage, task.pipeline_idx)
                return
            mark_cutting_prepared(j, self.cutting_cfg)
            if task.pipeline_idx is None:
                raise RuntimeError(f"Circuit-cutting pre completion missing pipeline_idx for job {j.job_id}")
            if self._cutting_uses_spawn_children(j):
                self._spawn_cutting_child_jobs(j, task.pipeline_idx)
                return
            if self._maybe_enqueue_pre_dqc_subroutines(j, task.pipeline_idx):
                return
            self._enqueue_stage_at(j, task.pipeline_idx)
            return
        if task.stage in CUT_POST_STAGES:
            next_stage = cutting_next_post_stage(task.stage)
            if next_stage is not None:
                self._enqueue_cutting_stage(j, next_stage, task.pipeline_idx)
                return
            mark_cutting_post_completed(j, self.cutting_cfg)
            if task.pipeline_idx is None:
                raise RuntimeError(f"Circuit-cutting post completion missing pipeline_idx for job {j.job_id}")
            if self._enqueue_post_dqc_subroutines(j, task.pipeline_idx):
                return
            self._enqueue_after_idx(j, task.pipeline_idx, allow_post_hooks=False)
            return
        raise RuntimeError(f"Unknown circuit-cutting stage {task.stage}")

    def _on_qem_stage_done(self, task: Task) -> None:
        j = task.job
        if j is None:
            raise RuntimeError("QEM task missing job")
        if task.stage in QEM_PRE_STAGES:
            next_stage = qem_next_pre_stage(task.stage)
            if next_stage is not None:
                self._enqueue_qem_stage(j, next_stage, task.pipeline_idx)
                return
            mark_qem_calibrated(j, self.qem_cfg)
            if task.pipeline_idx is None:
                raise RuntimeError(f"QEM pre completion missing pipeline_idx for job {j.job_id}")
            if self._maybe_enqueue_pre_dqc_subroutines(j, task.pipeline_idx):
                return
            self._enqueue_stage_at(j, task.pipeline_idx)
            return
        if task.stage in QEM_POST_STAGES:
            next_stage = qem_next_post_stage(task.stage)
            if next_stage is not None:
                self._enqueue_qem_stage(j, next_stage, task.pipeline_idx)
                return
            mark_qem_applied(j, self.qem_cfg)
            if task.pipeline_idx is None:
                raise RuntimeError(f"QEM post completion missing pipeline_idx for job {j.job_id}")
            if self._enqueue_post_dqc_subroutines(j, task.pipeline_idx):
                return
            self._enqueue_after_idx(j, task.pipeline_idx, allow_post_hooks=False)
            return
        raise RuntimeError(f"Unknown QEM stage {task.stage}")

    def _handle_qec_after_dqc(self, job: JobSpec, pipeline_idx: Optional[int]) -> None:
        if not self._qec_is_full_stage():
            return
        need_init = "qec_total_rounds" not in job.meta
        if not need_init:
            rounds_done = int(job.meta.get("qec_rounds_done", 0))
            total_rounds = int(job.meta.get("qec_total_rounds", 0))
            pending = int(job.meta.get("qec_pending", 0))
            wait_round = bool(job.meta.get("qec_wait_round", False))
            wait_final = bool(job.meta.get("qec_wait_final", False))
            # Some workloads contain multiple DQC phases in one pipeline. Once a QEC
            # round-plan is fully drained for one phase, initialize a fresh round-plan
            # for the next DQC phase.
            if total_rounds > 0 and rounds_done >= total_rounds and pending == 0 and not wait_round and not wait_final:
                for key in (
                    "qec_total_rounds",
                    "qec_round_exec_s",
                    "qec_rounds_done",
                    "qec_pending",
                    "qec_wait_round",
                    "qec_wait_final",
                    "qec_decoder",
                    "qec_decode_runs",
                    "qec_decode_warm",
                    "qec_exec_total_s",
                ):
                    if key in job.meta:
                        del job.meta[key]
                need_init = True
        if need_init:
            qec_total = self._qec_execution_only_s(job) * self._dqc_exec_multiplier(job)
            ensure_qec_state(job, qec_total, self.qec_cfg)
        stages = handle_after_dqc(job, self.qec_cfg)
        for st in stages:
            self._enqueue_qec_stage(job, st, pipeline_idx)

    def _on_qec_apply_done(self, job: JobSpec, pipeline_idx: Optional[int]) -> None:
        stages, advance_pipeline = handle_after_apply(job, self.qec_cfg)
        for st in stages:
            self._enqueue_qec_stage(job, st, pipeline_idx)
        if advance_pipeline:
            if pipeline_idx is None:
                raise RuntimeError(f"QEC completion missing pipeline_idx for job {job.job_id}")
            next_idx = self._next_stage_idx(job, pipeline_idx)
            if next_idx is None:
                self._assert_qec_complete(job)
                self._release_dqc_region(job)
                self.job_end[job.job_id] = self.now
                return
            self._enqueue_stage_at(job, next_idx)

    def _enqueue_after_idx(self, job: JobSpec, idx: int, *, allow_post_hooks: bool = True) -> None:
        stage = self._stage_at(job, idx)
        if stage == "RECV_QA":
            if bool(job.meta.pop("qa_load_shed_resume", False)):
                pass
            else:
                decision = self._qa_dqc_routing_decision(job)
                if decision.action == "reroute":
                    job.meta["skip_dqc"] = True
                    job.meta["qa_load_shed_revisit"] = True
                    job.meta["qa_load_shed_extra_reads"] = int(decision.extra_reads)
                    job.meta["qa_load_shed_target_reads"] = int(decision.target_reads)
                    job.meta["qa_load_shed_predicted_qa_finish_s"] = float(decision.predicted_qa_finish_s)
                    job.meta["qa_load_shed_predicted_dqc_ready_s"] = float(decision.predicted_dqc_ready_s)
                    self.dqc_skipped_jobs.add(job.job_id)
                    self.dqc_skipped_load_shed_jobs.add(job.job_id)
                    self._enqueue_qa_load_shed_sequence(job, idx, decision.extra_reads)
                    return
                if decision.action == "skip":
                    job.meta["skip_dqc"] = True
                    self.dqc_skipped_jobs.add(job.job_id)
                    if isinstance(self.quality_model, BacklogAwareLoadSheddingModel):
                        self.dqc_skipped_load_shed_jobs.add(job.job_id)
                    else:
                        self.dqc_skipped_quality_jobs.add(job.job_id)
        if stage == "RECV_DQC" and allow_post_hooks:
            job.meta["qem_post_pending"] = bool(self.qem_cfg.enabled)
            job.meta["cutting_post_pending"] = bool(self.cutting_cfg.enabled)
            if self._enqueue_post_dqc_subroutines(job, idx):
                return
        next_idx = self._next_stage_idx(job, idx)
        if next_idx is None:
            if bool(job.meta.get("cutting_child_job", False)):
                self._release_dqc_region(job)
                self._on_cutting_child_complete(job)
                return
            self._assert_qec_complete(job)
            self._release_dqc_region(job)
            self.job_end[job.job_id] = self.now
            return
        if job.meta.get("skip_dqc") and self._stage_at(job, next_idx) in (
            "TRANSFORM",
            "SEND_DQC",
            "DQC_CTRL_STAGE",
            "DQC",
            "DQC_CTRL_READOUT",
            "RECV_DQC",
        ):
            next_idx = self._next_non_dqc_idx(job, idx)
            if next_idx is None:
                self._release_dqc_region(job)
                self.job_end[job.job_id] = self.now
                return
        next_stage = self._stage_at(job, next_idx)
        if next_stage == "SEND_DQC":
            if self._maybe_enqueue_pre_dqc_subroutines(job, next_idx):
                return
        if next_stage == "DQC_CTRL_STAGE" and self._stage_at(job, idx) == "SEND_DQC":
            self._enter_dqc_segment(job)
        self._enqueue_stage_at(job, next_idx)

    def run(self) -> None:
        while self._evq:
            ev = heapq.heappop(self._evq)
            self._advance_time(ev.time)

            if ev.kind == "JOB_ARRIVE":
                job: JobSpec = ev.payload
                self.job_start[job.job_id] = self.now
                self._enqueue_stage_at(job, 0)
                self._dispatch_all()
            elif ev.kind == "TASK_DONE":
                task: Task = ev.payload
                self._on_task_done(task)
                self._dispatch_all()
            else:
                raise ValueError(f"Unknown event kind {ev.kind}")

    def report(self) -> Dict[str, Any]:
        total_time = max(self.job_end.values()) if self.job_end else 0.0
        makespans = {jid: self.job_end[jid] - self.job_start[jid] for jid in self.job_end}

        def node_capacity_units(name: str) -> float:
            node = self.graph.nodes[name]
            base = self._base_node_name(name)
            if base in ("CPU", "GPU"):
                return node.memory_gb
            if base in ("QA", "DQC"):
                return node.qubits
            return node.num_devices

        util = {}
        for dev in self.resources:
            cap = node_capacity_units(dev)
            if total_time > 0 and cap > 0:
                util[dev] = self.device_busy[dev] / (total_time * cap)
            else:
                util[dev] = 0.0
        avg_q = {
            dev: (self.queue_area[dev] / total_time if total_time > 0 else 0.0)
            for dev in self.resources
        }
        util_group = {}
        avg_q_group = {}
        if total_time > 0:
            for base, names in self.node_groups.items():
                denom = sum(node_capacity_units(n) for n in names)
                if denom <= 0:
                    util_group[base] = 0.0
                else:
                    util_group[base] = sum(self.device_busy[n] for n in names) / (total_time * denom)
                avg_q_group[base] = (sum(self.queue_area[n] for n in names) / total_time) / max(1, len(names))
        # Keep capacity-normalized utilization (do not overwrite with per-device averages).

        stage_wait_summary = {st: qstats(ws) for st, ws in self.stage_waits.items()}

        capacity_by_base: Dict[str, float] = {}
        for name, node in self.graph.nodes.items():
            base = self._base_node_name(name)
            if base in ("CPU", "GPU"):
                cap = node.memory_gb
            elif base in ("QA", "DQC"):
                cap = float(node.qubits)
            else:
                cap = float(node.num_devices)
            capacity_by_base[base] = capacity_by_base.get(base, 0.0) + cap

        busy_by_base: Dict[str, float] = {}
        for dev, busy in self.device_busy.items():
            base = self._base_node_name(dev)
            busy_by_base[base] = busy_by_base.get(base, 0.0) + busy

        utilization_by_base: Dict[str, float] = {}
        utilization_capacity_by_base: Dict[str, float] = {}
        if total_time > 0:
            for base, busy in busy_by_base.items():
                cap = capacity_by_base.get(base, 0)
                utilization_capacity_by_base[base] = (busy / (total_time * cap)) if cap > 0 else 0.0
            for base in self.node_groups:
                busy_wall = self.busy_wall_by_base.get(base, 0.0)
                utilization_by_base[base] = (busy_wall / total_time) if total_time > 0 else 0.0

        orchestration_service_time_s = 0.0
        orchestration_wait_time_s = 0.0
        for st, t in self.stage_service_time.items():
            if st in ORCH_STAGES:
                orchestration_service_time_s += t
        for st, t in self.stage_wait_time.items():
            if st in ORCH_STAGES:
                orchestration_wait_time_s += t
        orchestration_time_s = orchestration_service_time_s + orchestration_wait_time_s

        subroutine_service_time_s: Dict[str, float] = {}
        subroutine_wait_time_s: Dict[str, float] = {}
        subroutine_task_count: Dict[str, int] = {}
        for name, stages in SUBROUTINE_STAGE_GROUPS.items():
            subroutine_service_time_s[name] = sum(self.stage_service_time.get(st, 0.0) for st in stages)
            subroutine_wait_time_s[name] = sum(self.stage_wait_time.get(st, 0.0) for st in stages)
            subroutine_task_count[name] = 0

        subroutine_intervals: Dict[str, List[tuple[float, float]]] = {
            name: [] for name in SUBROUTINE_STAGE_GROUPS
        }
        subroutine_latencies: Dict[str, List[float]] = {
            name: [] for name in SUBROUTINE_STAGE_GROUPS
        }
        subroutine_first_start_s: Dict[str, float] = {}
        subroutine_last_end_s: Dict[str, float] = {}
        dqc_intervals: List[tuple[float, float]] = []

        for entries in self.job_task_log.values():
            for entry in entries:
                st = entry.get("stage")
                if st is None:
                    continue
                start_s = float(entry.get("start_s", 0.0))
                end_s = float(entry.get("end_s", start_s))
                if end_s < start_s:
                    end_s = start_s
                if st == "DQC":
                    dqc_intervals.append((start_s, end_s))
                for name, stages in SUBROUTINE_STAGE_GROUPS.items():
                    if st in stages:
                        subroutine_task_count[name] += 1
                        subroutine_intervals[name].append((start_s, end_s))
                        wait_s = max(0.0, float(entry.get("wait_s", 0.0)))
                        dur_s = max(0.0, float(entry.get("duration_s", end_s - start_s)))
                        subroutine_latencies[name].append(wait_s + dur_s)
                        if name not in subroutine_first_start_s:
                            subroutine_first_start_s[name] = start_s
                        else:
                            subroutine_first_start_s[name] = min(subroutine_first_start_s[name], start_s)
                        if name not in subroutine_last_end_s:
                            subroutine_last_end_s[name] = end_s
                        else:
                            subroutine_last_end_s[name] = max(subroutine_last_end_s[name], end_s)

        dqc_merged = merge_intervals(dqc_intervals)
        dqc_active_union_s = interval_total(dqc_merged)

        subroutine_wall_span_s: Dict[str, float] = {name: 0.0 for name in SUBROUTINE_STAGE_GROUPS}
        subroutine_active_union_s: Dict[str, float] = {name: 0.0 for name in SUBROUTINE_STAGE_GROUPS}
        subroutine_latency_mean_s: Dict[str, float] = {name: 0.0 for name in SUBROUTINE_STAGE_GROUPS}
        subroutine_latency_p50_s: Dict[str, float] = {name: 0.0 for name in SUBROUTINE_STAGE_GROUPS}
        subroutine_latency_p95_s: Dict[str, float] = {name: 0.0 for name in SUBROUTINE_STAGE_GROUPS}
        subroutine_overlap_with_dqc_ratio: Dict[str, float] = {
            name: 0.0 for name in SUBROUTINE_STAGE_GROUPS
        }
        subroutine_latency_estimated: Dict[str, bool] = {
            name: False for name in SUBROUTINE_STAGE_GROUPS
        }
        for name in SUBROUTINE_STAGE_GROUPS:
            merged = merge_intervals(subroutine_intervals.get(name, []))
            active_union = interval_total(merged)
            subroutine_active_union_s[name] = active_union
            if name in subroutine_first_start_s and name in subroutine_last_end_s:
                subroutine_wall_span_s[name] = max(
                    0.0, subroutine_last_end_s[name] - subroutine_first_start_s[name]
                )
            lats = subroutine_latencies.get(name, [])
            if lats:
                lat_stats = qstats(lats)
                subroutine_latency_mean_s[name] = float(lat_stats.get("mean", 0.0))
                subroutine_latency_p50_s[name] = float(lat_stats.get("p50", 0.0))
                subroutine_latency_p95_s[name] = float(lat_stats.get("p95", 0.0))
            if active_union > 0.0 and dqc_merged:
                subroutine_overlap_with_dqc_ratio[name] = interval_overlap(merged, dqc_merged) / active_union

        qec_fluid_total_service = sum(self.qec_fluid_service_equiv_s.values())
        if self._qec_is_fluid():
            subroutine_service_time_s["qec"] = subroutine_service_time_s.get("qec", 0.0) + qec_fluid_total_service
            subroutine_wait_time_s["qec"] = subroutine_wait_time_s.get("qec", 0.0) + self.qec_fluid_stall_overhead_s
            subroutine_task_count["qec"] = subroutine_task_count.get("qec", 0) + int(self.qec_fluid_rounds_total)
            if not subroutine_intervals.get("qec"):
                # Fluid QEC has no explicit staged tasks; tie wall span to DQC execution window
                # and use mean-per-round latency estimates from aggregate service/wait totals.
                if dqc_merged:
                    subroutine_first_start_s["qec"] = dqc_merged[0][0]
                    subroutine_last_end_s["qec"] = dqc_merged[-1][1]
                    subroutine_wall_span_s["qec"] = max(0.0, dqc_merged[-1][1] - dqc_merged[0][0])
                    subroutine_active_union_s["qec"] = dqc_active_union_s
                    subroutine_overlap_with_dqc_ratio["qec"] = 1.0 if dqc_active_union_s > 0.0 else 0.0
                rounds = max(1, int(subroutine_task_count.get("qec", 0)))
                avg_lat = (
                    float(subroutine_service_time_s.get("qec", 0.0))
                    + float(subroutine_wait_time_s.get("qec", 0.0))
                ) / float(rounds)
                subroutine_latency_mean_s["qec"] = avg_lat
                subroutine_latency_p50_s["qec"] = avg_lat
                subroutine_latency_p95_s["qec"] = avg_lat
                subroutine_latency_estimated["qec"] = True

        subroutine_configs = {
            "backend_execution": {
                "dqc_allocation_mode": self.cfg.dqc_allocation_mode,
                "dqc_partition_count": self.cfg.dqc_partition_count,
                "dqc_partition_qubits": self.cfg.dqc_partition_qubits,
            },
            "qec": {
                "enabled": bool(self.qec_cfg.enabled),
                "model": self.qec_cfg.model,
                "mode": self.qec_cfg.mode,
                "decoder": self.qec_cfg.decoder,
                "decode_device": self.qec_cfg.decode_device,
                "compute_mode": self.qec_cfg.compute_mode,
                "code_family": self.qec_cfg.code_family,
                "code_distance": self.qec_cfg.code_distance,
                "code_instances": self.qec_cfg.code_instances,
                "code_data_qubits": self.qec_cfg.code_data_qubits,
                "code_checks": self.qec_cfg.code_checks,
                "syndrome_bits_per_check": self.qec_cfg.syndrome_bits_per_check,
                "feedback_bits_per_data_qubit": self.qec_cfg.feedback_bits_per_data_qubit,
                "code_rate": self.qec_cfg.code_rate,
                "bp_iterations": self.qec_cfg.bp_iterations,
                "neural_model_params_m": self.qec_cfg.neural_model_params_m,
                "fluid_reference_active_dqc": self.qec_cfg.fluid_reference_active_dqc,
                "fluid_max_rho": self.qec_cfg.fluid_max_rho,
            },
            "compilation": {
                "enabled": bool(self.compilation_cfg.enabled),
                "variant": self.compilation_cfg.variant,
                "compile_device": self.compilation_cfg.compile_device,
            },
            "circuit_cutting": {
                "enabled": bool(self.cutting_cfg.enabled),
                "variant": self.cutting_cfg.variant,
                "optimizer_device": self.cutting_cfg.optimizer_device,
                "reconstruction_device": self.cutting_cfg.reconstruction_device,
                "scheduling_mode": self.cutting_cfg.scheduling_mode,
                "max_scheduler_fragments": self.cutting_cfg.max_scheduler_fragments,
            },
            "qem": {
                "enabled": bool(self.qem_cfg.enabled),
                "variant": self.qem_cfg.variant,
                "calibration_device": self.qem_cfg.calibration_device,
                "apply_device": self.qem_cfg.apply_device,
            },
            "control": {
                "controller_provider": self.control_runtime_model.controller_provider,
                "control_variant": self.control_runtime_model.control_variant,
                "control_link_mode": self.control_runtime_model.control_link_mode(),
                "qa_result_mode": self.control_runtime_model.qa_result_mode,
                "dqc_result_mode": self.control_runtime_model.dqc_result_mode,
                "qa_result_payload_scale": self.control_runtime_model.qa_result_payload_scale,
                "dqc_result_payload_scale": self.control_runtime_model.dqc_result_payload_scale,
                "dqc_ctrl_stage_extra_s": self.control_runtime_model.dqc_ctrl_stage_extra_s,
                "dqc_ctrl_postprocess_s": self.control_runtime_model.dqc_ctrl_postprocess_s,
            },
        }
        qec_fluid_metrics = {
            "active_dqc_peak": int(self._qec_fluid_active_dqc_peak),
            "rounds_total": int(round(self.qec_fluid_rounds_total)),
            "stall_overhead_s": float(self.qec_fluid_stall_overhead_s),
            "service_ctrl_s": float(self.qec_fluid_service_equiv_s.get("ctrl", 0.0)),
            "service_decode_s": float(self.qec_fluid_service_equiv_s.get("decode", 0.0)),
            "service_syndrome_link_s": float(self.qec_fluid_service_equiv_s.get("syndrome_link", 0.0)),
            "service_feedback_link_s": float(self.qec_fluid_service_equiv_s.get("feedback_link", 0.0)),
            "service_total_s": float(qec_fluid_total_service),
            "rho_ctrl_peak": float(self.qec_fluid_rho_peak.get("ctrl", 0.0)),
            "rho_decode_peak": float(self.qec_fluid_rho_peak.get("decode", 0.0)),
            "rho_syndrome_link_peak": float(self.qec_fluid_rho_peak.get("syndrome_link", 0.0)),
            "rho_feedback_link_peak": float(self.qec_fluid_rho_peak.get("feedback_link", 0.0)),
        }

        cpf_exec_by_base: Dict[str, float] = {base: 0.0 for base in capacity_by_base}
        cpf_total_by_base: Dict[str, float] = {base: 0.0 for base in capacity_by_base}
        if self.job_end:
            crit_jid = max(self.job_end, key=self.job_end.get)
            crit_total = self.job_end[crit_jid] - self.job_start.get(crit_jid, 0.0)
            if crit_total <= 0:
                crit_total = total_time
            for entry in self.job_task_log.get(crit_jid, []):
                base = entry["base"]
                dur = float(entry.get("duration_s", 0.0))
                wait = float(entry.get("wait_s", 0.0))
                cpf_exec_by_base[base] = cpf_exec_by_base.get(base, 0.0) + dur
                cpf_total_by_base[base] = cpf_total_by_base.get(base, 0.0) + dur + wait
            if crit_total > 0:
                for base in list(cpf_exec_by_base):
                    cpf_exec_by_base[base] = cpf_exec_by_base[base] / crit_total
                    cpf_total_by_base[base] = cpf_total_by_base[base] / crit_total

        dti_plan_values: List[float] = []
        total_payload_plan = 0.0
        total_work_plan = 0.0
        for jid in self.job_end:
            job = self.jobs_by_id.get(jid)
            if job is None:
                continue
            payloads = job.meta.get("payload_bytes", {})
            payload_sum = sum(payloads.values())
            pipeline = self._job_pipeline(job)
            work = 0.0
            if "QA" in pipeline:
                work += float(job.qa_shots)
            if "DQC" in pipeline:
                work += float(job.dqc_num_circuits * job.dqc_shots)
            if work > 0:
                dti_plan_values.append(payload_sum / work)
            else:
                dti_plan_values.append(0.0)
            total_payload_plan += payload_sum
            total_work_plan += work
        dti_plan_sys = (total_payload_plan / total_work_plan) if total_work_plan > 0 else 0.0

        dti_exec_values: List[float] = []
        total_payload_exec = 0.0
        total_work_exec = 0.0
        for jid, entries in self.job_task_log.items():
            job = self.jobs_by_id.get(jid)
            if job is None:
                continue
            payloads = job.meta.get("payload_bytes", {})
            payload_exec = 0.0
            work_exec = 0.0
            for entry in entries:
                st = entry.get("stage")
                if st in TX_STAGES:
                    payload_exec += float(payloads.get(st, 0))
                if st == "QA":
                    work_exec += float(job.qa_shots)
                if st == "DQC":
                    work_exec += float(job.dqc_num_circuits * job.dqc_shots)
            if work_exec > 0:
                dti_exec_values.append(payload_exec / work_exec)
            total_payload_exec += payload_exec
            total_work_exec += work_exec
        dti_exec_sys = (total_payload_exec / total_work_exec) if total_work_exec > 0 else 0.0
        makespan_values = list(makespans.values())

        return {
            "policy": getattr(self.policy, "name", type(self.policy).__name__),
            "total_time_s": total_time,
            "utilization": util,
            "utilization_group": util_group,
            "busy_wall_by_base": dict(self.busy_wall_by_base),
            "utilization_wall_by_base": utilization_by_base,
            "utilization_capacity_by_base": utilization_capacity_by_base,
            "avg_queue_len": avg_q,
            "avg_queue_len_group": avg_q_group,
            "makespans": makespans,
            "makespan_mean_s": float(qstats(makespan_values).get("mean", 0.0)),
            "makespan_p50_s": quantile(makespan_values, 0.50),
            "makespan_p95_s": quantile(makespan_values, 0.95),
            "makespan_p99_s": quantile(makespan_values, 0.99),
            "stage_waits": stage_wait_summary,
            "batch_counts": dict(self.batch_counts),
            "dqc_skipped_jobs": len(self.dqc_skipped_jobs),
            "dqc_skipped_quality_jobs": len(self.dqc_skipped_quality_jobs),
            "dqc_skipped_load_shed_jobs": len(self.dqc_skipped_load_shed_jobs),
            "busy_by_base": busy_by_base,
            "capacity_by_base": capacity_by_base,
            "utilization_by_base": utilization_by_base,
            "wait_time_by_base": dict(self.wait_time_by_base),
            "service_time_by_base": dict(self.service_time_by_base),
            "stage_service_time": dict(self.stage_service_time),
            "stage_wait_time": dict(self.stage_wait_time),
            "orchestration_time_s": orchestration_time_s,
            "orchestration_service_time_s": orchestration_service_time_s,
            "orchestration_wait_time_s": orchestration_wait_time_s,
            "subroutine_service_time_s": subroutine_service_time_s,
            "subroutine_wait_time_s": subroutine_wait_time_s,
            "subroutine_task_count": subroutine_task_count,
            "subroutine_first_start_s": subroutine_first_start_s,
            "subroutine_last_end_s": subroutine_last_end_s,
            "subroutine_wall_span_s": subroutine_wall_span_s,
            "subroutine_active_union_s": subroutine_active_union_s,
            "subroutine_latency_mean_s": subroutine_latency_mean_s,
            "subroutine_latency_p50_s": subroutine_latency_p50_s,
            "subroutine_latency_p95_s": subroutine_latency_p95_s,
            "subroutine_overlap_with_dqc_ratio": subroutine_overlap_with_dqc_ratio,
            "subroutine_latency_estimated": subroutine_latency_estimated,
            "subroutine_compute_memory_peak_gb": dict(self.subroutine_compute_memory_peak_gb),
            "subroutine_buffer_peak_bytes": dict(self.subroutine_buffer_peak_bytes),
            "subroutine_memory_peak_gb": dict(self.subroutine_memory_peak_gb),
            "subroutine_configs": subroutine_configs,
            "qec_fluid": qec_fluid_metrics,
            "cpf_exec_by_base": cpf_exec_by_base,
            "cpf_total_by_base": cpf_total_by_base,
            "dti_plan_per_job": dti_plan_values,
            "dti_plan_sys": dti_plan_sys,
            "dti_plan_total_payload_bytes": total_payload_plan,
            "dti_plan_total_work": total_work_plan,
            "dti_per_job": dti_exec_values,
            "dti_sys": dti_exec_sys,
            "dti_total_payload_bytes": total_payload_exec,
            "dti_total_work": total_work_exec,
            "dti_exec_per_job": dti_exec_values,
            "dti_exec_sys": dti_exec_sys,
            "dti_exec_total_payload_bytes": total_payload_exec,
            "dti_exec_total_work": total_work_exec,
        }

    def runtime_breakdown(self, job: JobSpec) -> Dict[str, Any]:
        pipeline = self._job_pipeline(job)
        stages: Dict[str, Dict[str, float | str]] = {}
        total = 0.0
        for stage in pipeline:
            dev, dur = self._stage_device_and_duration(job, stage, record_grounding_trace=False)
            stages[stage] = {"device": dev, "time_s": dur}
            total += dur
        return {
            "total_time_s": total,
            "host_model": self.host_model,
            "circuit_model": self.circuit_model,
            "stages": stages,
        }


class HCUGraphSimStep(HCUGraphSim):
    """Discrete-time variant of the graph simulator (fixed dt)."""

    def __init__(
        self,
        graph: HCUCompleteGraph,
        qa_model: DWaveQAModel,
        dqc_model: IBMDQCModel,
        classical: ClassicalRuntimeModel = ClassicalRuntimeModel(),
        stage_model: StageRuntimeModel = StageRuntimeModel(),
        host_model: str = "ops",
        circuit_model: str = "depth",
        policy: PolicyBase = FIFOPolicy(),
        cfg: StepConfig = StepConfig(),
        qec: QECConfig = QECConfig(),
        compilation: CompilationConfig = CompilationConfig(),
        cutting: CircuitCuttingConfig = CircuitCuttingConfig(),
        qem: QEMConfig = QEMConfig(),
        quality_model: Optional[Any] = None,
        allow_qpu_link: bool = False,
    ):
        super().__init__(
            graph=graph,
            qa_model=qa_model,
            dqc_model=dqc_model,
            classical=classical,
            stage_model=stage_model,
            host_model=host_model,
            circuit_model=circuit_model,
            policy=policy,
            cfg=SimConfig(horizon_s=cfg.horizon_s, seed=cfg.seed),
            qec=qec,
            compilation=compilation,
            cutting=cutting,
            qem=qem,
            quality_model=quality_model,
            allow_qpu_link=allow_qpu_link,
        )
        self.step_cfg = cfg
        self._pending_jobs: List[JobSpec] = []
        self._pending_idx = 0
        self._running: Dict[Device, List[RunningTask]] = {n: [] for n in self.resources}

    def schedule_job_arrival(self, job: JobSpec) -> None:
        self._validate_payloads(job)
        self._reset_job_runtime_meta(job)
        self._pending_jobs.append(job)

    def run(self) -> None:
        self._pending_jobs.sort(key=lambda j: j.arrive_time_s)
        self._pending_idx = 0

        dt = self.step_cfg.dt_s
        horizon = self.step_cfg.horizon_s

        while self.now < horizon and self._has_work():
            self._enqueue_arrivals()
            self._dispatch_all_step()

            # accumulate queue and busy time for this step
            for dev, res in self.resources.items():
                self.queue_area[dev] += len(res.queue) * dt
            for dev, running in self._running.items():
                base = self._base_node_name(dev)
                for rt in running:
                    self.device_busy[dev] += min(dt, rt.remaining_s) * self._capacity_units(rt.task, base)
            for base, names in self.node_groups.items():
                if any(self.resources[name].devices_in_use > 0 for name in names):
                    self.busy_wall_by_base[base] = self.busy_wall_by_base.get(base, 0.0) + dt

            self.now += dt
            self._advance_running(dt)

    def _has_work(self) -> bool:
        if self._pending_idx < len(self._pending_jobs):
            return True
        for res in self.resources.values():
            if res.queue or res.devices_in_use > 0:
                return True
        return False

    def _enqueue_arrivals(self) -> None:
        while self._pending_idx < len(self._pending_jobs):
            job = self._pending_jobs[self._pending_idx]
            if job.arrive_time_s > self.now:
                break
            self.job_start[job.job_id] = self.now
            self._enqueue_stage_at(job, 0)
            self._pending_idx += 1

    def _dispatch_all_step(self) -> None:
        progressed = True
        while progressed:
            progressed = False
            self.policy.maybe_form_batches(self)

            for dev, res in self.resources.items():
                while res.queue:
                    eligible = [t for t in res.queue if self._task_fits(res, t)]
                    if not eligible:
                        break
                    proxy = SimpleNamespace(name=res.name, queue=eligible)
                    task = self.policy.pick_next_task(proxy, self.now, self)
                    if task is None:
                        break
                    try:
                        res.queue.remove(task)
                    except ValueError:
                        break
                    if task.device != dev:
                        task.device = dev
                    wait = self.now - task.enqueued_at
                    self.stage_waits.setdefault(task.stage, []).append(wait)
                    base = self._base_node_name(dev)
                    self._on_task_start(task)
                    res.devices_in_use += 1
                    if base in ("CPU", "GPU"):
                        res.memory_in_use_gb += res.effective_mem_gb(task)
                    elif base in ("QA", "DQC"):
                        res.qubits_in_use += task.qubits
                    self._running[dev].append(RunningTask(task=task, remaining_s=task.duration_s))
                    progressed = True

    def _advance_running(self, dt: float) -> None:
        for dev, running in self._running.items():
            completed: List[RunningTask] = []
            for rt in running:
                rt.remaining_s -= dt
                if rt.remaining_s <= 0.0:
                    completed.append(rt)
            if not completed:
                continue
            for rt in completed:
                running.remove(rt)
                self._on_task_done(rt.task)
        self._dispatch_all_step()


def make_portfolio_job(
    job_id: int,
    arrive_t: float,
    rng: random.Random,
    small: bool = True,
) -> JobSpec:
    if small:
        qa_shots = rng.randint(300, 900)
        dqc_shots = rng.randint(100, 400)
        dqc_num_circuits = rng.choice([16, 32, 48])
        circ_len = rng.uniform(50.0, 90.0)
    else:
        qa_shots = rng.randint(900, 2000)
        dqc_shots = rng.randint(400, 1200)
        dqc_num_circuits = rng.choice([64, 96, 128])
        circ_len = rng.uniform(80.0, 140.0)

    return JobSpec(
        job_id=job_id,
        arrive_time_s=arrive_t,
        workload="portfolio_sweep",
        qa_shots=qa_shots,
        dqc_num_circuits=dqc_num_circuits,
        dqc_shots=dqc_shots,
        dqc_circuit_len_us=circ_len,
    )


def build_jobs_from_arrivals(
    rng: random.Random,
    arrivals: List[float],
    p_large: float = 0.3,
    phase_shift: bool = False,
) -> List[JobSpec]:
    jobs: List[JobSpec] = []
    T = arrivals[-1] if arrivals else 0.0
    for i, t in enumerate(arrivals):
        if not phase_shift:
            is_large = rng.random() < p_large
        else:
            if T <= 0:
                is_large = rng.random() < p_large
            else:
                frac = t / T
                p = 0.10 + 0.50 * frac
                is_large = rng.random() < p
        jobs.append(make_portfolio_job(i, t, rng, small=not is_large))
    return jobs


def build_jobs_static(
    rng: random.Random,
    n_jobs: int,
    p_large: float = 0.3,
    phase_shift: bool = False,
) -> List[JobSpec]:
    arrivals = [0.0 for _ in range(n_jobs)]
    return build_jobs_from_arrivals(rng, arrivals, p_large=p_large, phase_shift=phase_shift)


def quantiles(xs: List[float]) -> Dict[str, float]:
    return qstats(xs)


def summarize_report(rep: Dict[str, Any]) -> Dict[str, Any]:
    makespans = list(rep["makespans"].values())
    ms = quantiles(makespans)
    qa_w = rep["stage_waits"].get("QA", {"n": 0})
    dqc_w = rep["stage_waits"].get("DQC", {"n": 0})
    qbat = rep["stage_waits"].get("QA_BATCH", {"n": 0})
    dbat = rep["stage_waits"].get("DQC_BATCH", {"n": 0})
    batch_counts = rep.get("batch_counts", {})

    total_time = rep["total_time_s"]
    n_done = len(rep["makespans"])
    throughput = (n_done / total_time) if total_time > 0 else 0.0

    util_src = rep.get("utilization_wall_by_base", {})
    q_src = rep.get("avg_queue_len_group", rep["avg_queue_len"])

    busy_by_base = rep.get("busy_by_base", {})
    capacity_by_base = rep.get("capacity_by_base", {})
    util_by_base = rep.get("utilization_wall_by_base", rep.get("utilization_by_base", {}))
    util_cap_by_base = rep.get("utilization_capacity_by_base", {})
    wait_by_base = rep.get("wait_time_by_base", {})
    service_by_base = rep.get("service_time_by_base", {})
    cpf_by_base = rep.get("cpf_total_by_base", rep.get("cpf_exec_by_base", {}))
    dti_values = rep.get("dti_per_job", [])
    dti_q = quantiles(dti_values)
    dti_sys = rep.get("dti_sys", 0.0)
    dti_plan_values = rep.get("dti_plan_per_job", [])
    dti_plan_q = quantiles(dti_plan_values)
    dti_plan_sys = rep.get("dti_plan_sys", 0.0)
    sub_svc = rep.get("subroutine_service_time_s", {})
    sub_wait = rep.get("subroutine_wait_time_s", {})
    sub_tasks = rep.get("subroutine_task_count", {})
    sub_first = rep.get("subroutine_first_start_s", {})
    sub_last = rep.get("subroutine_last_end_s", {})
    sub_span = rep.get("subroutine_wall_span_s", {})
    sub_active = rep.get("subroutine_active_union_s", {})
    sub_lat_mean = rep.get("subroutine_latency_mean_s", {})
    sub_lat_p50 = rep.get("subroutine_latency_p50_s", {})
    sub_lat_p95 = rep.get("subroutine_latency_p95_s", {})
    sub_overlap_dqc = rep.get("subroutine_overlap_with_dqc_ratio", {})
    sub_lat_est = rep.get("subroutine_latency_estimated", {})
    sub_compute_mem = rep.get("subroutine_compute_memory_peak_gb", {})
    sub_buffer_peak = rep.get("subroutine_buffer_peak_bytes", {})
    sub_mem_peak = rep.get("subroutine_memory_peak_gb", {})
    sub_cfg = rep.get("subroutine_configs", {})
    backend_cfg = sub_cfg.get("backend_execution", {})
    qec_cfg = sub_cfg.get("qec", {})
    qec_fluid = rep.get("qec_fluid", {})
    compilation_cfg = sub_cfg.get("compilation", {})
    cutting_cfg = sub_cfg.get("circuit_cutting", {})
    qem_cfg = sub_cfg.get("qem", {})
    ctrl_cfg = sub_cfg.get("control", {})

    total_service_mass = sum(max(0.0, float(service_by_base.get(base, 0.0))) for base in service_by_base)
    total_wait_mass = sum(max(0.0, float(wait_by_base.get(base, 0.0))) for base in wait_by_base)
    total_time_mass = total_service_mass + total_wait_mass

    def bf(base: str) -> float:
        svc = max(0.0, float(service_by_base.get(base, 0.0)))
        if total_service_mass <= 0.0:
            return 0.0
        return svc / total_service_mass

    def wf(base: str) -> float:
        if total_wait_mass <= 0.0:
            return 0.0
        return max(0.0, float(wait_by_base.get(base, 0.0))) / total_wait_mass

    def wr(base: str) -> float:
        denom = service_by_base.get(base, 0.0)
        if denom <= 0:
            return 0.0
        return wait_by_base.get(base, 0.0) / denom

    oor = (
        max(0.0, float(rep.get("orchestration_time_s", 0.0) or 0.0)) / total_time_mass
        if total_time_mass > 0.0
        else 0.0
    )
    stage_service = rep.get("stage_service_time", {})
    qef_qa = (
        max(0.0, float(stage_service.get("QA", 0.0) or 0.0)) / total_service_mass
        if total_service_mass > 0.0
        else 0.0
    )
    qef_dqc = (
        max(0.0, float(stage_service.get("DQC", 0.0) or 0.0)) / total_service_mass
        if total_service_mass > 0.0
        else 0.0
    )
    que_qa = (
        stage_service.get("QA", 0.0) / busy_by_base.get("QA", 0.0)
        if busy_by_base.get("QA", 0.0) > 0.0
        else 0.0
    )
    que_dqc = (
        stage_service.get("DQC", 0.0) / busy_by_base.get("DQC", 0.0)
        if busy_by_base.get("DQC", 0.0) > 0.0
        else 0.0
    )

    cab = 0.0
    bases = [b for b in ("CPU", "GPU", "QA_CTRL", "DQC_CTRL", "QA", "DQC") if b in util_by_base]
    if (
        util_by_base.get("QEC_DEDICATED", 0.0) > 0.0
        or service_by_base.get("QEC_DEDICATED", 0.0) > 0.0
        or wait_by_base.get("QEC_DEDICATED", 0.0) > 0.0
    ):
        bases.append("QEC_DEDICATED")
    if bases:
        uvals = [util_by_base.get(b, 0.0) for b in bases]
        umax = max(uvals) if uvals else 0.0
        if umax > 0:
            ubar = sum(uvals) / len(uvals)
            var = sum((u - ubar) ** 2 for u in uvals) / len(uvals)
            cab = 1.0 - ((var ** 0.5) / umax)

    bottleneck_service = max(bases, key=bf) if bases else ""
    bottleneck_wait = max(bases, key=wf) if bases else ""
    bottleneck_cpf = max(bases, key=lambda b: cpf_by_base.get(b, 0.0)) if bases else ""

    return {
        "policy": rep["policy"],
        "jobs_completed": n_done,
        "total_time_s": total_time,
        "throughput_jobs_per_s": throughput,
        "makespan_mean_s": ms.get("mean", 0.0),
        "makespan_p50_s": ms.get("p50", 0.0),
        "makespan_p95_s": ms.get("p95", 0.0),
        "makespan_p99_s": ms.get("p99", 0.0),
        "qa_wait_p95_s": qa_w.get("p95", 0.0),
        "dqc_wait_p95_s": dqc_w.get("p95", 0.0),
        "qa_batches_n": batch_counts.get("QA_BATCH", qbat.get("n", 0)),
        "dqc_batches_n": batch_counts.get("DQC_BATCH", dbat.get("n", 0)),
        "dqc_skipped_jobs": rep.get("dqc_skipped_jobs", 0),
        "dqc_skipped_quality_jobs": rep.get("dqc_skipped_quality_jobs", 0),
        "dqc_skipped_load_shed_jobs": rep.get("dqc_skipped_load_shed_jobs", 0),
        "util_cpu": util_src.get("CPU", 0.0),
        "util_gpu": util_src.get("GPU", 0.0),
        "util_qa_ctrl": util_src.get("QA_CTRL", 0.0),
        "util_dqc_ctrl": util_src.get("DQC_CTRL", 0.0),
        "util_qa": util_src.get("QA", 0.0),
        "util_dqc": util_src.get("DQC", 0.0),
        "util_qec_dedicated": util_src.get("QEC_DEDICATED", 0.0),
        "util_cap_cpu": util_cap_by_base.get("CPU", 0.0),
        "util_cap_gpu": util_cap_by_base.get("GPU", 0.0),
        "util_cap_qa_ctrl": util_cap_by_base.get("QA_CTRL", 0.0),
        "util_cap_dqc_ctrl": util_cap_by_base.get("DQC_CTRL", 0.0),
        "util_cap_qa": util_cap_by_base.get("QA", 0.0),
        "util_cap_dqc": util_cap_by_base.get("DQC", 0.0),
        "util_cap_qec_dedicated": util_cap_by_base.get("QEC_DEDICATED", 0.0),
        "avgq_cpu": q_src.get("CPU", 0.0),
        "avgq_gpu": q_src.get("GPU", 0.0),
        "avgq_qa_ctrl": q_src.get("QA_CTRL", 0.0),
        "avgq_dqc_ctrl": q_src.get("DQC_CTRL", 0.0),
        "avgq_qa": q_src.get("QA", 0.0),
        "avgq_dqc": q_src.get("DQC", 0.0),
        "avgq_qec_dedicated": q_src.get("QEC_DEDICATED", 0.0),
        "bf_cpu": bf("CPU"),
        "bf_gpu": bf("GPU"),
        "bf_qa_ctrl": bf("QA_CTRL"),
        "bf_dqc_ctrl": bf("DQC_CTRL"),
        "bf_qa": bf("QA"),
        "bf_dqc": bf("DQC"),
        "bf_qec_dedicated": bf("QEC_DEDICATED"),
        "wr_cpu": wr("CPU"),
        "wr_gpu": wr("GPU"),
        "wr_qa_ctrl": wr("QA_CTRL"),
        "wr_dqc_ctrl": wr("DQC_CTRL"),
        "wr_qa": wr("QA"),
        "wr_dqc": wr("DQC"),
        "wr_qec_dedicated": wr("QEC_DEDICATED"),
        "wf_cpu": wf("CPU"),
        "wf_gpu": wf("GPU"),
        "wf_qa_ctrl": wf("QA_CTRL"),
        "wf_dqc_ctrl": wf("DQC_CTRL"),
        "wf_qa": wf("QA"),
        "wf_dqc": wf("DQC"),
        "wf_qec_dedicated": wf("QEC_DEDICATED"),
        "ooi": oor,
        "oor": oor,
        "qef_qa": qef_qa,
        "qef_dqc": qef_dqc,
        "que_qa": que_qa,
        "que_dqc": que_dqc,
        "cab": cab,
        "cpf_cpu": cpf_by_base.get("CPU", 0.0),
        "cpf_gpu": cpf_by_base.get("GPU", 0.0),
        "cpf_qa_ctrl": cpf_by_base.get("QA_CTRL", 0.0),
        "cpf_dqc_ctrl": cpf_by_base.get("DQC_CTRL", 0.0),
        "cpf_qa": cpf_by_base.get("QA", 0.0),
        "cpf_dqc": cpf_by_base.get("DQC", 0.0),
        "cpf_qec_dedicated": cpf_by_base.get("QEC_DEDICATED", 0.0),
        "bottleneck": bottleneck_service,
        "bottleneck_metric": "service_fraction",
        "bottleneck_service": bottleneck_service,
        "bottleneck_wait": bottleneck_wait,
        "bottleneck_cpf": bottleneck_cpf,
        "dti_sys": dti_sys,
        "dti_mean": dti_q.get("mean", 0.0),
        "dti_p50": dti_q.get("p50", 0.0),
        "dti_p95": dti_q.get("p95", 0.0),
        "dti_p99": dti_q.get("p99", 0.0),
        "dti_exec_sys": dti_sys,
        "dti_exec_mean": dti_q.get("mean", 0.0),
        "dti_exec_p50": dti_q.get("p50", 0.0),
        "dti_exec_p95": dti_q.get("p95", 0.0),
        "dti_exec_p99": dti_q.get("p99", 0.0),
        "dti_plan_sys": dti_plan_sys,
        "dti_plan_mean": dti_plan_q.get("mean", 0.0),
        "dti_plan_p50": dti_plan_q.get("p50", 0.0),
        "dti_plan_p95": dti_plan_q.get("p95", 0.0),
        "dti_plan_p99": dti_plan_q.get("p99", 0.0),
        "qec_service_s": sub_svc.get("qec", 0.0),
        "qec_wait_s": sub_wait.get("qec", 0.0),
        "qec_tasks_n": sub_tasks.get("qec", 0),
        "qec_first_start_s": sub_first.get("qec", 0.0),
        "qec_last_end_s": sub_last.get("qec", 0.0),
        "qec_span_s": sub_span.get("qec", 0.0),
        "qec_active_union_s": sub_active.get("qec", 0.0),
        "qec_latency_mean_s": sub_lat_mean.get("qec", 0.0),
        "qec_latency_p50_s": sub_lat_p50.get("qec", 0.0),
        "qec_latency_p95_s": sub_lat_p95.get("qec", 0.0),
        "qec_overlap_dqc_ratio": sub_overlap_dqc.get("qec", 0.0),
        "qec_latency_estimated": sub_lat_est.get("qec", False),
        "qec_compute_mem_peak_gb": sub_compute_mem.get("qec", 0.0),
        "qec_buffer_peak_bytes": sub_buffer_peak.get("qec", 0),
        "qec_memory_peak_gb": sub_mem_peak.get("qec", 0.0),
        "qec_enabled": qec_cfg.get("enabled", False),
        "qec_model": qec_cfg.get("model", "full_stage"),
        "qec_mode": qec_cfg.get("mode", ""),
        "qec_decoder": qec_cfg.get("decoder", ""),
        "qec_decode_device": qec_cfg.get("decode_device", ""),
        "qec_compute_mode": qec_cfg.get("compute_mode", "shared"),
        "dqc_allocation_mode": backend_cfg.get("dqc_allocation_mode", "monolithic_cohort"),
        "dqc_partition_count": backend_cfg.get("dqc_partition_count", 1),
        "dqc_partition_qubits": backend_cfg.get("dqc_partition_qubits", 0),
        "qec_code_family": qec_cfg.get("code_family", ""),
        "qec_code_distance": qec_cfg.get("code_distance", 0),
        "qec_code_instances": qec_cfg.get("code_instances", 0),
        "qec_code_data_qubits": qec_cfg.get("code_data_qubits", 0),
        "qec_code_checks": qec_cfg.get("code_checks", 0),
        "qec_syndrome_bits_per_check": qec_cfg.get("syndrome_bits_per_check", 0.0),
        "qec_feedback_bits_per_data_qubit": qec_cfg.get("feedback_bits_per_data_qubit", 0.0),
        "qec_code_rate": qec_cfg.get("code_rate", 0.0),
        "qec_bp_iterations": qec_cfg.get("bp_iterations", 0),
        "qec_bp_osd_order": qec_cfg.get("bp_osd_order", 0),
        "qec_neural_model_params_m": qec_cfg.get("neural_model_params_m", 0.0),
        "qec_window_rounds": qec_cfg.get("window_rounds", 0),
        "qec_overlap_rounds": qec_cfg.get("overlap_rounds", 0),
        "qec_commit_delay_rounds": qec_cfg.get("commit_delay_rounds", 0),
        "qec_parallel_windows": qec_cfg.get("parallel_windows", 1),
        "qec_stream_latency_s": qec_cfg.get("stream_latency_s", 0.0),
        "qec_feedforward_delay_s": qec_cfg.get("feedforward_delay_s", 0.0),
        "qec_decoder_timeout_s": qec_cfg.get("decoder_timeout_s", 0.0),
        "qec_logical_error_per_round": qec_cfg.get("logical_error_per_round", 0.0),
        "qec_speculation_accuracy": qec_cfg.get("speculation_accuracy", 1.0),
        "qec_misprediction_penalty_s": qec_cfg.get("misprediction_penalty_s", 0.0),
        "qec_check_weight": qec_cfg.get("check_weight", 0),
        "qec_variable_degree": qec_cfg.get("variable_degree", 0),
        "qec_syndrome_circuit_depth": qec_cfg.get("syndrome_circuit_depth", 0),
        "qec_ancilla_qubits": qec_cfg.get("ancilla_qubits", 0),
        "qec_loss_detection_rate": qec_cfg.get("loss_detection_rate", 0.0),
        "qec_erasure_conversion_gain": qec_cfg.get("erasure_conversion_gain", 0.0),
        "qec_fluid_reference_active_dqc": qec_cfg.get("fluid_reference_active_dqc", 0),
        "qec_fluid_max_rho": qec_cfg.get("fluid_max_rho", 0.0),
        "qec_fluid_rounds_total": qec_fluid.get("rounds_total", 0),
        "qec_fluid_stall_overhead_s": qec_fluid.get("stall_overhead_s", 0.0),
        "qec_fluid_service_total_s": qec_fluid.get("service_total_s", 0.0),
        "qec_fluid_service_ctrl_s": qec_fluid.get("service_ctrl_s", 0.0),
        "qec_fluid_service_decode_s": qec_fluid.get("service_decode_s", 0.0),
        "qec_fluid_service_syndrome_link_s": qec_fluid.get("service_syndrome_link_s", 0.0),
        "qec_fluid_service_feedback_link_s": qec_fluid.get("service_feedback_link_s", 0.0),
        "qec_fluid_active_dqc_peak": qec_fluid.get("active_dqc_peak", 0),
        "qec_fluid_rho_ctrl_peak": qec_fluid.get("rho_ctrl_peak", 0.0),
        "qec_fluid_rho_decode_peak": qec_fluid.get("rho_decode_peak", 0.0),
        "qec_fluid_rho_syndrome_link_peak": qec_fluid.get("rho_syndrome_link_peak", 0.0),
        "qec_fluid_rho_feedback_link_peak": qec_fluid.get("rho_feedback_link_peak", 0.0),
        "compilation_service_s": sub_svc.get("compilation", 0.0),
        "compilation_wait_s": sub_wait.get("compilation", 0.0),
        "compilation_tasks_n": sub_tasks.get("compilation", 0),
        "compilation_first_start_s": sub_first.get("compilation", 0.0),
        "compilation_last_end_s": sub_last.get("compilation", 0.0),
        "compilation_span_s": sub_span.get("compilation", 0.0),
        "compilation_active_union_s": sub_active.get("compilation", 0.0),
        "compilation_latency_mean_s": sub_lat_mean.get("compilation", 0.0),
        "compilation_latency_p50_s": sub_lat_p50.get("compilation", 0.0),
        "compilation_latency_p95_s": sub_lat_p95.get("compilation", 0.0),
        "compilation_overlap_dqc_ratio": sub_overlap_dqc.get("compilation", 0.0),
        "compilation_latency_estimated": sub_lat_est.get("compilation", False),
        "compilation_compute_mem_peak_gb": sub_compute_mem.get("compilation", 0.0),
        "compilation_buffer_peak_bytes": sub_buffer_peak.get("compilation", 0),
        "compilation_memory_peak_gb": sub_mem_peak.get("compilation", 0.0),
        "compilation_enabled": compilation_cfg.get("enabled", False),
        "compilation_variant": compilation_cfg.get("variant", ""),
        "compilation_compile_device": compilation_cfg.get("compile_device", ""),
        "cutting_service_s": sub_svc.get("circuit_cutting", 0.0),
        "cutting_wait_s": sub_wait.get("circuit_cutting", 0.0),
        "cutting_tasks_n": sub_tasks.get("circuit_cutting", 0),
        "cutting_first_start_s": sub_first.get("circuit_cutting", 0.0),
        "cutting_last_end_s": sub_last.get("circuit_cutting", 0.0),
        "cutting_span_s": sub_span.get("circuit_cutting", 0.0),
        "cutting_active_union_s": sub_active.get("circuit_cutting", 0.0),
        "cutting_latency_mean_s": sub_lat_mean.get("circuit_cutting", 0.0),
        "cutting_latency_p50_s": sub_lat_p50.get("circuit_cutting", 0.0),
        "cutting_latency_p95_s": sub_lat_p95.get("circuit_cutting", 0.0),
        "cutting_overlap_dqc_ratio": sub_overlap_dqc.get("circuit_cutting", 0.0),
        "cutting_latency_estimated": sub_lat_est.get("circuit_cutting", False),
        "cutting_compute_mem_peak_gb": sub_compute_mem.get("circuit_cutting", 0.0),
        "cutting_buffer_peak_bytes": sub_buffer_peak.get("circuit_cutting", 0),
        "cutting_memory_peak_gb": sub_mem_peak.get("circuit_cutting", 0.0),
        "cutting_enabled": cutting_cfg.get("enabled", False),
        "cutting_variant": cutting_cfg.get("variant", ""),
        "cutting_optimizer_device": cutting_cfg.get("optimizer_device", ""),
        "cutting_reconstruction_device": cutting_cfg.get("reconstruction_device", ""),
        "cutting_scheduling_mode": cutting_cfg.get("scheduling_mode", "multiplier_only"),
        "cutting_max_scheduler_fragments": cutting_cfg.get("max_scheduler_fragments", 0),
        "qem_service_s": sub_svc.get("qem", 0.0),
        "qem_wait_s": sub_wait.get("qem", 0.0),
        "qem_tasks_n": sub_tasks.get("qem", 0),
        "qem_first_start_s": sub_first.get("qem", 0.0),
        "qem_last_end_s": sub_last.get("qem", 0.0),
        "qem_span_s": sub_span.get("qem", 0.0),
        "qem_active_union_s": sub_active.get("qem", 0.0),
        "qem_latency_mean_s": sub_lat_mean.get("qem", 0.0),
        "qem_latency_p50_s": sub_lat_p50.get("qem", 0.0),
        "qem_latency_p95_s": sub_lat_p95.get("qem", 0.0),
        "qem_overlap_dqc_ratio": sub_overlap_dqc.get("qem", 0.0),
        "qem_latency_estimated": sub_lat_est.get("qem", False),
        "qem_compute_mem_peak_gb": sub_compute_mem.get("qem", 0.0),
        "qem_buffer_peak_bytes": sub_buffer_peak.get("qem", 0),
        "qem_memory_peak_gb": sub_mem_peak.get("qem", 0.0),
        "qem_enabled": qem_cfg.get("enabled", False),
        "qem_variant": qem_cfg.get("variant", ""),
        "qem_calibration_device": qem_cfg.get("calibration_device", ""),
        "qem_apply_device": qem_cfg.get("apply_device", ""),
        "controller_provider": ctrl_cfg.get("controller_provider", "generic"),
        "control_variant": ctrl_cfg.get("control_variant", "host_relay"),
        "control_link_mode": ctrl_cfg.get("control_link_mode", "none"),
        "qa_result_mode": ctrl_cfg.get("qa_result_mode", "classified"),
        "dqc_result_mode": ctrl_cfg.get("dqc_result_mode", "classified"),
        "qa_result_payload_scale": ctrl_cfg.get("qa_result_payload_scale"),
        "dqc_result_payload_scale": ctrl_cfg.get("dqc_result_payload_scale"),
        "dqc_ctrl_stage_extra_s": ctrl_cfg.get("dqc_ctrl_stage_extra_s", 0.0),
        "dqc_ctrl_postprocess_s": ctrl_cfg.get("dqc_ctrl_postprocess_s"),
    }


def run_policy_once(
    *,
    graph: HCUCompleteGraph,
    qa_model: DWaveQAModel,
    dqc_model: IBMDQCModel,
    sim_cfg: SimConfig,
    jobs: List[JobSpec],
    policy: PolicyBase,
    static_load: bool = False,
    qec: QECConfig = QECConfig(),
    compilation: CompilationConfig = CompilationConfig(),
    cutting: CircuitCuttingConfig = CircuitCuttingConfig(),
    qem: QEMConfig = QEMConfig(),
    control_runtime: ControlRuntimeModel = ControlRuntimeModel(),
    quality_model: Optional[Any] = None,
    allow_qpu_link: bool = False,
) -> Dict[str, Any]:
    jobs_copy = copy.deepcopy(jobs)
    if static_load:
        for j in jobs_copy:
            j.arrive_time_s = 0.0
    sim = HCUGraphSim(
        graph=graph,
        qa_model=qa_model,
        dqc_model=dqc_model,
        policy=policy,
        cfg=sim_cfg,
        qec=qec,
        compilation=compilation,
        cutting=cutting,
        qem=qem,
        control_runtime=control_runtime,
        quality_model=quality_model,
        allow_qpu_link=allow_qpu_link,
    )
    for j in jobs_copy:
        sim.schedule_job_arrival(j)
    sim.run()
    return sim.report()


def compare_policies_to_csv(
    *,
    csv_path: str,
    graph: HCUCompleteGraph,
    qa_model: DWaveQAModel,
    dqc_model: IBMDQCModel,
    sim_cfg: SimConfig,
    jobs: List[JobSpec],
    policies: List[PolicyBase],
    static_load: bool = False,
    qec: QECConfig = QECConfig(),
    compilation: CompilationConfig = CompilationConfig(),
    cutting: CircuitCuttingConfig = CircuitCuttingConfig(),
    qem: QEMConfig = QEMConfig(),
    control_runtime: ControlRuntimeModel = ControlRuntimeModel(),
    allow_qpu_link: bool = False,
) -> List[Dict[str, Any]]:
    rows: List[Dict[str, Any]] = []
    for pol in policies:
        rep = run_policy_once(
            graph=graph,
            qa_model=qa_model,
            dqc_model=dqc_model,
            sim_cfg=sim_cfg,
            jobs=jobs,
            policy=pol,
            static_load=static_load,
            qec=qec,
            compilation=compilation,
            cutting=cutting,
            qem=qem,
            control_runtime=control_runtime,
            allow_qpu_link=allow_qpu_link,
        )
        rows.append(summarize_report(rep))

    if rows:
        fieldnames = list(rows[0].keys())
        with open(csv_path, "w", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=fieldnames)
            writer.writeheader()
            for row in rows:
                writer.writerow(row)

    return rows


__all__ = [
    "ABO",
    "ABOConfig",
    "HOBA",
    "HOBAConfig",
    "HCUGraphSim",
    "HCUGraphSimStep",
    "GMPCfg",
    "GMPPolicy",
    "MaxPressureCfg",
    "MaxPressurePolicy",
    "QECConfig",
    "CompilationConfig",
    "CircuitCuttingConfig",
    "QEMConfig",
    "FIFOPolicy",
    "TimeoutBatchCfg",
    "TimeoutBatchPolicy",
    "SimConfig",
    "StepConfig",
    "build_jobs_static",
    "build_jobs_from_arrivals",
    "compare_policies_to_csv",
]
