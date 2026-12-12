"""Event-driven HCU simulator.

Note: advanced subroutine orchestration (QEC/QEM/cutting/compilation variants)
is implemented in ``HCUGraphSim``. ``HCUSim`` remains the lightweight baseline.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Tuple
from types import SimpleNamespace

import heapq
import random
import statistics

from hybridqc.simulator.policies.legacy import FIFO, PolicyBase
from hybridqc.hcu.links import NVQLinkModel
from hybridqc.simulator.engine.runtime import resolve_stage_device_and_duration
from hybridqc.hcu.runtime_profiles import (
    ClassicalRuntimeModel,
    ControlRuntimeModel,
    DWaveQAModel,
    IBMDQCModel,
    StageRuntimeModel,
)
from .routing import next_non_tx_stage, stage_to_base
from hybridqc.simulator.workloads.spec import Device, JobSpec, STAGES, Stage


@dataclass
class Resource:
    name: Device
    num_devices: int
    memory_gb: float = 0.0
    qubits: int = 0
    devices_in_use: int = 0
    memory_in_use_gb: float = 0.0
    qubits_in_use: int = 0
    queue: List["Task"] = field(default_factory=list)

    def can_start(self, task: "Task", base: str) -> bool:
        if base in ("CPU", "GPU"):
            if self.devices_in_use >= self.num_devices:
                return False
            if self.memory_gb > 0.0 and task.mem_gb > 0.0:
                return (self.memory_in_use_gb + task.mem_gb) <= self.memory_gb
            return True
        if base in ("QA", "DQC"):
            if self.qubits <= 0 or task.qubits <= 0:
                return True
            return (self.qubits_in_use + task.qubits) <= self.qubits
        return self.devices_in_use < self.num_devices


@dataclass(order=True)
class Event:
    time: float
    seq: int
    kind: str = field(compare=False)
    task: "Task" = field(compare=False)


@dataclass
class Task:
    job: Optional[JobSpec]
    stage: Stage
    device: Device
    duration_s: float
    enqueued_at: float
    mem_gb: float = 0.0
    qubits: int = 0
    info: Dict[str, Any] = field(default_factory=dict)


@dataclass
class SimKnobs:
    cpu_num_devices: int = 4
    gpu_num_devices: int = 4
    cpu_memory_gb: float = 256.0
    gpu_memory_gb: float = 320.0
    qa_qubits: int = 5_000
    dqc_qubits: int = 127
    qa_ctrl_num_devices: int = 1
    dqc_ctrl_num_devices: int = 1


class HCUSim:
    def __init__(
        self,
        knobs: SimKnobs = SimKnobs(),
        nvq: NVQLinkModel = NVQLinkModel(),
        qa: DWaveQAModel = DWaveQAModel(),
        dqc: IBMDQCModel = IBMDQCModel(),
        classical: ClassicalRuntimeModel = ClassicalRuntimeModel(),
        stage_model: StageRuntimeModel = StageRuntimeModel(),
        control_runtime: ControlRuntimeModel = ControlRuntimeModel(),
        host_model: str = "ops",
        circuit_model: str = "depth",
        policy: PolicyBase = FIFO(),
        seed: int = 0,
    ):
        self.rng = random.Random(seed)
        self.knobs = knobs

        self.nvq = nvq
        self.qa_model = qa
        self.dqc_model = dqc
        self.classical_model = classical
        self.stage_model = stage_model
        self.control_runtime_model = control_runtime
        # host_model: "ops" (preferred) or "time" (fallback to t_*_cpu_s/t_*_gpu_s)
        # circuit_model: "depth" (preferred) or "gates" (use gate counts)
        self.host_model = host_model
        self.circuit_model = circuit_model

        self.policy = policy

        self.resources: Dict[Device, Resource] = {
            "CPU": Resource("CPU", knobs.cpu_num_devices, memory_gb=knobs.cpu_memory_gb),
            "GPU": Resource("GPU", knobs.gpu_num_devices, memory_gb=knobs.gpu_memory_gb),
            "QA_CTRL": Resource("QA_CTRL", knobs.qa_ctrl_num_devices),
            "QA": Resource("QA", 1, qubits=knobs.qa_qubits),
            "DQC_CTRL": Resource("DQC_CTRL", knobs.dqc_ctrl_num_devices),
            "DQC": Resource("DQC", 1, qubits=knobs.dqc_qubits),
        }

        self.now: float = 0.0
        self._evq: List[Event] = []
        self._seq: int = 0

        self.job_start: Dict[int, float] = {}
        self.job_end: Dict[int, float] = {}
        self.device_busy_time: Dict[Device, float] = {k: 0.0 for k in self.resources}
        self.device_queue_area: Dict[Device, float] = {k: 0.0 for k in self.resources}

        self.stage_waits: Dict[Stage, List[float]] = {s: [] for s in STAGES}
        self.stage_waits.update({"QA_BATCH": [], "DQC_BATCH": []})
        self.job_waits: Dict[Stage, List[float]] = {s: [] for s in STAGES}

        self._qpu_burst_open_until: float = 0.0

    def submit_jobs(self, jobs: List[JobSpec]) -> None:
        for j in jobs:
            self._validate_payloads(j)
            self.job_start[j.job_id] = self.now
            self._enqueue_stage(j, "PRE")

    def run(self) -> None:
        self._dispatch_all()
        while self._evq:
            ev = heapq.heappop(self._evq)
            self._advance_time(ev.time)
            self._on_task_done(ev.task)
            self._dispatch_all()

    def report(self) -> Dict[str, Any]:
        makespans = {
            jid: self.job_end[jid] - self.job_start[jid] for jid in self.job_end
        }
        total_time = max(self.job_end.values()) if self.job_end else 0.0


        def cap_units(res: Resource) -> float:
            if res.name in ("CPU", "GPU"):
                return res.memory_gb
            if res.name in ("QA", "DQC"):
                return float(res.qubits)
            return float(res.num_devices)

        util = {}
        for dev, res in self.resources.items():
            cap = cap_units(res)
            if total_time > 0 and cap > 0:
                util[dev] = self.device_busy_time[dev] / (total_time * cap)
            else:
                util[dev] = 0.0
        avg_q_len = {

            dev: (self.device_queue_area[dev] / total_time if total_time > 0 else 0.0)
            for dev in self.resources
        }

        stage_wait_summary = self._summarize_waits(self.stage_waits)
        job_wait_summary = self._summarize_waits(self.job_waits)

        return {
            "policy": getattr(self.policy, "name", type(self.policy).__name__),
            "total_time_s": total_time,
            "utilization": util,
            "avg_queue_len": avg_q_len,
            "makespans_s": makespans,
            "stage_waits": stage_wait_summary,
            "job_waits": job_wait_summary,
        }

    def runtime_breakdown(self, job: JobSpec) -> Dict[str, Any]:
        pipeline = self._job_pipeline(job)
        stages: Dict[str, Dict[str, float | str]] = {}
        total = 0.0
        for stage in pipeline:
            dev, dur = self._stage_device_and_duration(job, stage)
            stages[stage] = {"device": dev, "time_s": dur}
            total += dur
        return {
            "total_time_s": total,
            "host_model": self.host_model,
            "circuit_model": self.circuit_model,
            "stages": stages,
        }

    def _job_pipeline(self, job: JobSpec) -> Tuple[Stage, ...]:
        return job.pipeline if job.pipeline is not None else STAGES

    def _next_stage(self, job: JobSpec, stage: Stage) -> Optional[Stage]:
        pipeline = self._job_pipeline(job)
        try:
            idx = pipeline.index(stage)
        except ValueError as exc:
            raise ValueError(f"Stage '{stage}' not in pipeline for job {job.job_id}") from exc
        if idx + 1 >= len(pipeline):
            return None
        return pipeline[idx + 1]

    def _validate_payloads(self, job: JobSpec) -> None:
        for field in ("qa_in_bytes", "qa_out_bytes", "dqc_in_bytes", "dqc_out_bytes"):
            if getattr(job, field) < 0:
                raise ValueError(f"{field} must be >= 0 for job {job.job_id}")

    def queue_plus_running(self, device: Device) -> int:
        res = self.resources[device]
        return len(res.queue) + res.devices_in_use

    def node_workload(self, device: Device) -> float:
        res = self.resources[device]
        queued = sum(t.duration_s for t in res.queue)
        if res.devices_in_use <= 0:
            return queued
        avg = (queued / len(res.queue)) if res.queue else 0.0
        return queued + res.devices_in_use * avg

    def stage_next_node(self, task: Task) -> Optional[Device]:
        if task.job is None:
            return None
        next_stage = next_non_tx_stage(self._job_pipeline(task.job), task.stage)
        if next_stage is None:
            return None
        return stage_to_base(
            next_stage,
            task.job,
            choose_classical=self.policy.choose_device_for_classical,
        )

    @staticmethod
    def _summarize_waits(waits_by_stage: Dict[Stage, List[float]]) -> Dict[str, Dict[str, float]]:
        summary: Dict[str, Dict[str, float]] = {}
        for st, waits in waits_by_stage.items():
            if waits:
                waits_sorted = sorted(waits)
                summary[st] = {
                    "mean": statistics.fmean(waits),
                    "p50": waits_sorted[int(0.50 * (len(waits_sorted) - 1))],
                    "p95": waits_sorted[int(0.95 * (len(waits_sorted) - 1))],
                    "p99": waits_sorted[int(0.99 * (len(waits_sorted) - 1))],
                    "n": len(waits),
                }
            else:
                summary[st] = {"n": 0}
        return summary

    def _advance_time(self, t: float) -> None:
        dt = t - self.now
        if dt > 0:
            for dev, res in self.resources.items():
                self.device_queue_area[dev] += len(res.queue) * dt
        self.now = t

    def _schedule_event(self, task: Task) -> None:
        self._seq += 1
        heapq.heappush(
            self._evq, Event(self.now + task.duration_s, self._seq, "TASK_DONE", task)
        )

    def _task_requirements(self, job: JobSpec, stage: Stage, device: Device) -> tuple[float, int]:
        if stage in ("PRE", "MID", "TRANSFORM", "POST"):
            return job.classical_mem_gb, 0
        if stage == "QA":
            return 0.0, job.qa_logical_qubits
        if stage == "DQC":
            return 0.0, job.dqc_logical_qubits
        return 0.0, 0

    def _task_fits(self, res: Resource, task: Task) -> bool:
        return res.can_start(task, res.name)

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

    def _dispatch_all(self) -> None:
        progressed = True
        while progressed:
            progressed = False

            self.policy.maybe_form_batches(self)

            for res in self.resources.values():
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

                    wait = self.now - task.enqueued_at
                    self.stage_waits.setdefault(task.stage, []).append(wait)
                    if task.stage not in ("QA_BATCH", "DQC_BATCH"):
                        self.job_waits.setdefault(task.stage, []).append(wait)

                    base = res.name
                    res.devices_in_use += 1
                    if base in ("QA", "DQC"):
                        res.qubits_in_use += task.qubits
                    else:
                        res.memory_in_use_gb += res.effective_mem_gb(task)

                    self.device_busy_time[res.name] += task.duration_s * self._capacity_units(task, base)
                    self._schedule_event(task)
                    progressed = True

    def _finish_task(self, task: Task) -> None:
        res = self.resources[task.device]
        base = res.name
        res.devices_in_use -= 1
        if base in ("QA", "DQC"):
            res.qubits_in_use -= task.qubits
        else:
            res.memory_in_use_gb -= res.effective_mem_gb(task)
        if res.devices_in_use < 0:
            raise RuntimeError("Resource underflow")
        if res.memory_in_use_gb < -1e-9 or res.qubits_in_use < 0:
            raise RuntimeError("Resource capacity underflow")

    def _on_task_done(self, task: Task) -> None:
        self._finish_task(task)

        if task.stage == "QA_BATCH":
            if len(task.info.get("jobs", [])) <= 1:
                raise RuntimeError("QA_BATCH must include multiple jobs")
            for j in task.info["jobs"]:
                self._enqueue_after_stage(j, "QA_CTRL_PROGRAM")
            return

        if task.stage == "DQC_BATCH":
            if len(task.info.get("jobs", [])) <= 1:
                raise RuntimeError("DQC_BATCH must include multiple jobs")
            for j in task.info["jobs"]:
                self._enqueue_after_stage(j, "DQC_CTRL_STAGE")
            return

        j = task.job
        if j is None:
            raise RuntimeError("Non-batch task missing job")

        self._enqueue_after_stage(j, task.stage)

    def _enqueue_after_stage(self, job: JobSpec, stage: Stage) -> None:
        next_stage = self._next_stage(job, stage)
        if next_stage is None:
            self.job_end[job.job_id] = self.now
            return
        self._enqueue_stage(job, next_stage)

    def _enqueue_stage(self, job: JobSpec, stage: Stage) -> None:
        dev, dur = self._stage_device_and_duration(job, stage)
        mem_gb, qubits = self._task_requirements(job, stage, dev)
        task = Task(
            job=job,
            stage=stage,
            device=dev,
            duration_s=dur,
            enqueued_at=self.now,
            mem_gb=mem_gb,
            qubits=qubits,
        )
        self.policy.on_enqueue(task, self)
        self.resources[dev].queue.append(task)

    def _stage_device_and_duration(
        self, job: JobSpec, stage: Stage
    ) -> Tuple[Device, float]:
        return resolve_stage_device_and_duration(
            job=job,
            stage=stage,
            host_model=self.host_model,
            choose_classical=self.policy.choose_device_for_classical,
            pick_host_node=lambda dev: dev,
            get_ctrl_node=lambda _job, base: base,
            get_qpu_node=lambda _job, base: base,
            base_node_name=lambda dev: dev,
            edge_time_s=lambda _src, _dst, payload: self.nvq.transfer_time_s(payload),
            circuit_len_us=self._job_circuit_len_us,
            classical_model=self.classical_model,
            stage_model=self.stage_model,
            qa_model=self.qa_model,
            dqc_model=self.dqc_model,
            control_runtime=self.control_runtime_model,
        )

    def _oldest_wait_s(self, res: Resource) -> float:
        if not res.queue:
            return 0.0
        return self.now - min(t.enqueued_at for t in res.queue)

    def _record_batch_waits(self, stage: Stage, selected: List[Task]) -> None:
        for t in selected:
            if t.job is None:
                continue
            wait = self.now - t.enqueued_at
            self.job_waits.setdefault(stage, []).append(wait)
            self.stage_waits.setdefault(stage, []).append(wait)

    def _form_qa_batch_timeout(self, max_tasks: int, max_wait_s: float) -> None:
        qa_res = self.resources["QA_CTRL"]
        qa_tasks = [t for t in qa_res.queue if t.stage == "QA_CTRL_PROGRAM"]
        if len(qa_tasks) <= 1:
            return
        if len(qa_tasks) < max_tasks and self._oldest_wait_s(qa_res) < max_wait_s:
            return

        qa_tasks.sort(key=lambda t: t.enqueued_at)
        selected = qa_tasks[:max_tasks]
        self._record_batch_waits("QA_CTRL_PROGRAM", selected)
        selected_ids = set(id(t) for t in selected)
        qa_res.queue = [t for t in qa_res.queue if id(t) not in selected_ids]

        batch_s = self.qa_model.program_time_s()

        qa_res.queue.insert(
            0,
            Task(
                job=None,
                stage="QA_BATCH",
                device="QA_CTRL",
                duration_s=batch_s,
                enqueued_at=self.now,
                info={"jobs": [t.job for t in selected if t.job is not None]},
            ),
        )

    def _form_dqc_batch_timeout(
        self, max_tasks: int, max_wait_s: float, max_total_exec: Optional[int]
    ) -> None:
        dqc_res = self.resources["DQC_CTRL"]
        dqc_tasks = [t for t in dqc_res.queue if t.stage == "DQC_CTRL_STAGE"]
        if len(dqc_tasks) <= 1:
            return
        if len(dqc_tasks) < max_tasks and self._oldest_wait_s(dqc_res) < max_wait_s:
            return

        dqc_tasks.sort(key=lambda t: t.enqueued_at)
        selected: List[Task] = []
        total_exec = 0

        for t in dqc_tasks:
            if len(selected) >= max_tasks:
                break
            j = t.job
            if j is None:
                continue
            n_exec = j.dqc_num_circuits * j.dqc_shots
            if max_total_exec is not None and total_exec + n_exec > max_total_exec:
                break
            selected.append(t)
            total_exec += n_exec

        if len(selected) <= 1:
            return

        self._record_batch_waits("DQC_CTRL_STAGE", selected)
        selected_ids = set(id(t) for t in selected)
        dqc_res.queue = [t for t in dqc_res.queue if id(t) not in selected_ids]

        total_s = self.dqc_model.subjob_overhead_s

        dqc_res.queue.insert(
            0,
            Task(
                job=None,
                stage="DQC_BATCH",
                device="DQC_CTRL",
                duration_s=total_s,
                enqueued_at=self.now,
                info={"jobs": [t.job for t in selected if t.job is not None]},
            ),
        )

    def _job_qubit_footprint(self, job: JobSpec, cfg) -> float:
        return job.dqc_logical_qubits * cfg.embed_overhead * cfg.guard_spacing

    def _form_dqc_batch_burst(self, cfg) -> None:
        dqc_res = self.resources["DQC_CTRL"]
        dqc_tasks = [t for t in dqc_res.queue if t.stage == "DQC_CTRL_STAGE"]
        if len(dqc_tasks) <= 1:
            return

        must_run = False
        slack_trigger = False
        if self._qpu_burst_open_until > self.now:
            must_run = True
        if cfg.tts_target_s > 0.0:
            for t in dqc_tasks:
                j = t.job
                if j is None:
                    continue
                start = self.job_start.get(j.job_id, 0.0)
                deadline = start + cfg.tts_target_s
                slack = deadline - (self.now + t.duration_s)
                if slack <= cfg.burst_slack_margin_s:
                    must_run = True
                    slack_trigger = True
                    break

        backlog_footprint = sum(
            self._job_qubit_footprint(t.job, cfg)
            for t in dqc_tasks
            if t.job is not None
        )
        backlog_full = backlog_footprint >= cfg.q_total * cfg.fill_threshold

        if not (must_run or backlog_full or len(dqc_tasks) >= cfg.min_batch_jobs):
            return

        if must_run and cfg.burst_open_s > 0.0:
            self._qpu_burst_open_until = max(self._qpu_burst_open_until, self.now + cfg.burst_open_s)
        if slack_trigger:
            backlog_full = True

        dqc_tasks.sort(key=lambda t: t.enqueued_at)
        seed = dqc_tasks[0]
        selected: List[Task] = []
        total_footprint = 0.0
        total_exec = 0
        total_locked = 0.0

        if seed.job is not None:
            seed_fp = self._job_qubit_footprint(seed.job, cfg)
            if seed_fp <= cfg.q_total:
                selected.append(seed)
                total_footprint += seed_fp
                total_exec += self._job_exec(seed.job)
                total_locked += self._job_predicted_dqc_time(seed.job)

        remaining = [t for t in dqc_tasks if t is not seed and t.job is not None]
        remaining.sort(
            key=lambda t: (
                self._job_qubit_footprint(t.job, cfg),
                t.enqueued_at,
            )
        )

        for t in remaining:
            if len(selected) >= cfg.max_batch_tasks:
                break
            j = t.job
            if j is None:
                continue
            fp = self._job_qubit_footprint(j, cfg)
            if total_footprint + fp > cfg.q_total:
                continue

            n_exec = self._job_exec(j)
            if total_exec + n_exec > cfg.max_total_exec:
                continue

            add_locked = self._job_predicted_dqc_time(j)
            if cfg.max_batch_locked_s is not None and (total_locked + add_locked) > cfg.max_batch_locked_s:
                continue

            selected.append(t)
            total_footprint += fp
            total_exec += n_exec
            total_locked += add_locked

        if len(selected) <= 1:
            return

        self._record_batch_waits("DQC_CTRL_STAGE", selected)
        selected_ids = set(id(t) for t in selected)
        dqc_res.queue = [t for t in dqc_res.queue if id(t) not in selected_ids]

        total_s = self.dqc_model.subjob_overhead_s

        dqc_res.queue.insert(
            0,
            Task(
                job=None,
                stage="DQC_BATCH",
                device="DQC_CTRL",
                duration_s=total_s,
                enqueued_at=self.now,
                info={"jobs": [t.job for t in selected if t.job is not None]},
            ),
        )

    def _form_qa_batch_hoba(self, cfg) -> None:
        qa_res = self.resources["QA_CTRL"]
        qa_tasks = [t for t in qa_res.queue if t.stage == "QA_CTRL_PROGRAM"]
        if len(qa_tasks) <= 1:
            return

        if self._oldest_wait_s(qa_res) >= cfg.qa_hard_timeout_s:
            qa_tasks.sort(key=lambda t: t.enqueued_at)
            selected = qa_tasks[: cfg.qa_max_batch_tasks]
            self._commit_qa_batch(selected)
            return

        qa_tasks.sort(key=lambda t: t.enqueued_at)
        selected: List[Task] = []

        P = self.qa_model.program_us * 1e-6
        selected.append(qa_tasks[0])

        for t in qa_tasks[1 : cfg.qa_max_batch_tasks]:
            marginal_benefit = P
            marginal_cost = cfg.qa_lambda * cfg.decision_quantum_s

            age = self.now - t.enqueued_at
            freshness_penalty = (
                0.0
                if age > cfg.decision_quantum_s
                else cfg.qa_lambda * (cfg.decision_quantum_s - age)
            )

            if marginal_benefit > (marginal_cost + freshness_penalty):
                selected.append(t)
            else:
                break

        if len(selected) <= 1:
            return

        self._commit_qa_batch(selected)

    def _commit_qa_batch(self, selected: List[Task]) -> None:
        qa_res = self.resources["QA_CTRL"]
        self._record_batch_waits("QA_CTRL_PROGRAM", selected)
        selected_ids = set(id(t) for t in selected)
        qa_res.queue = [t for t in qa_res.queue if id(t) not in selected_ids]

        batch_s = self.qa_model.program_time_s()

        qa_res.queue.insert(
            0,
            Task(
                job=None,
                stage="QA_BATCH",
                device="QA_CTRL",
                duration_s=batch_s,
                enqueued_at=self.now,
                info={"jobs": [t.job for t in selected if t.job is not None]},
            ),
        )

    def _form_dqc_batch_hoba(self, cfg) -> None:
        dqc_res = self.resources["DQC_CTRL"]
        dqc_tasks = [t for t in dqc_res.queue if t.stage == "DQC_CTRL_STAGE"]
        if len(dqc_tasks) <= 1:
            return

        if self._oldest_wait_s(dqc_res) >= cfg.dqc_hard_timeout_s:
            selected = self._select_dqc_batch_by_score(dqc_tasks, cfg)
            if len(selected) > 1:
                self._commit_dqc_batch(selected)
            return

        O = self.dqc_model.subjob_overhead_s

        dqc_tasks.sort(key=lambda t: t.enqueued_at)
        selected: List[Task] = [dqc_tasks[0]]

        total_exec = self._job_exec(selected[0].job)
        total_locked_s = self._job_predicted_dqc_time(selected[0].job)

        for t in dqc_tasks[1:]:
            if len(selected) >= cfg.dqc_max_batch_tasks:
                break
            j = t.job
            if j is None:
                continue

            n_exec = self._job_exec(j)
            if total_exec + n_exec > cfg.dqc_max_total_exec:
                break

            add_locked = self._job_predicted_dqc_time(j)
            if (
                cfg.dqc_max_batch_locked_s is not None
                and (total_locked_s + add_locked) > cfg.dqc_max_batch_locked_s
            ):
                break

            marginal_benefit = O
            marginal_cost = (
                cfg.dqc_mu * cfg.decision_quantum_s + cfg.dqc_beta_size * add_locked
            )

            age = self.now - t.enqueued_at
            freshness_penalty = (
                0.0
                if age > cfg.decision_quantum_s
                else cfg.dqc_mu * (cfg.decision_quantum_s - age)
            )

            if marginal_benefit > (marginal_cost + freshness_penalty):
                selected.append(t)
                total_exec += n_exec
                total_locked_s += add_locked
            else:
                break

        if len(selected) <= 1:
            return

        selected = self._fairness_adjust_dqc(selected, dqc_tasks, cfg)

        self._commit_dqc_batch(selected)

    def _fairness_adjust_dqc(self, selected: List[Task], pool: List[Task], cfg) -> List[Task]:
        selected_ids = set(id(t) for t in selected)
        remaining = [t for t in pool if id(t) not in selected_ids]
        if not remaining:
            return selected

        candidate = max(remaining, key=lambda t: (self.now - t.enqueued_at))
        j = candidate.job
        if j is None:
            return selected

        total_exec = sum(self._job_exec(t.job) for t in selected if t.job is not None)
        if total_exec + self._job_exec(j) > cfg.dqc_max_total_exec:
            return selected
        if len(selected) >= cfg.dqc_max_batch_tasks:
            return selected

        if cfg.dqc_max_batch_locked_s is not None:
            total_locked = sum(
                self._job_predicted_dqc_time(t.job)
                for t in selected
                if t.job is not None
            )
            if (
                total_locked + self._job_predicted_dqc_time(j)
                > cfg.dqc_max_batch_locked_s
            ):
                return selected

        return selected + [candidate]

    def _select_dqc_batch_by_score(self, tasks: List[Task], cfg) -> List[Task]:
        scored = []
        for t in tasks:
            j = t.job
            if j is None:
                continue
            age = self.now - t.enqueued_at
            pred = self._job_predicted_dqc_time(j)
            score = cfg.dqc_alpha_age * age - cfg.dqc_beta_size * pred
            scored.append((score, t))
        scored.sort(key=lambda x: x[0], reverse=True)

        selected: List[Task] = []
        total_exec = 0
        total_locked = 0.0

        for _, t in scored:
            if len(selected) >= cfg.dqc_max_batch_tasks:
                break
            j = t.job
            n_exec = self._job_exec(j)
            if total_exec + n_exec > cfg.dqc_max_total_exec:
                continue
            pred = self._job_predicted_dqc_time(j)
            if (
                cfg.dqc_max_batch_locked_s is not None
                and (total_locked + pred) > cfg.dqc_max_batch_locked_s
            ):
                continue
            selected.append(t)
            total_exec += n_exec
            total_locked += pred

        return selected

    def _commit_dqc_batch(self, selected: List[Task]) -> None:
        dqc_res = self.resources["DQC_CTRL"]
        self._record_batch_waits("DQC_CTRL_STAGE", selected)
        selected_ids = set(id(t) for t in selected)
        dqc_res.queue = [t for t in dqc_res.queue if id(t) not in selected_ids]

        total_s = self.dqc_model.subjob_overhead_s

        dqc_res.queue.insert(
            0,
            Task(
                job=None,
                stage="DQC_BATCH",
                device="DQC_CTRL",
                duration_s=total_s,
                enqueued_at=self.now,
                info={"jobs": [t.job for t in selected if t.job is not None]},
            ),
        )

    def _job_exec(self, j: JobSpec) -> int:
        return j.dqc_num_circuits * j.dqc_shots

    def _job_circuit_len_us(self, j: JobSpec) -> float:
        if self.circuit_model == "depth" and j.dqc_depth is not None:
            return self.dqc_model.circuit_len_us_from_depth(j.dqc_depth)
        if self.circuit_model == "gates" and j.gate_count_1q is not None and j.gate_count_2q is not None:
            return self.dqc_model.circuit_len_us_from_gates(j.gate_count_1q, j.gate_count_2q)
        return j.dqc_circuit_len_us

    def _job_predicted_dqc_time(self, j: JobSpec) -> float:
        per_circuit_us, per_shot_us = self.dqc_model.overheads_us(j)
        return self.dqc_model.exec_time_s(
            j.dqc_num_circuits,
            j.dqc_shots,
            self._job_circuit_len_us(j),
            per_circuit_overhead_us=per_circuit_us,
            per_shot_overhead_us=per_shot_us,
        )

    def _ops_stage_time(self, ops: Optional[float], device: Device) -> Optional[float]:
        if ops is None:
            return None
        return self.classical_model.ops_time_s(ops, device)


__all__ = ["Event", "HCUSim", "Resource", "SimKnobs", "Task"]
