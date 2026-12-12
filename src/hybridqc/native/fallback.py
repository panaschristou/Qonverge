"""Python fallback for the frozen native schema.

This implements the normalized native execution schema:

- event-driven dispatch over queued normalized tasks
- resource-capacity checks with explicit queueing
- DQC backend allocation modes
- policy-driven queue selection
- normalized compilation, QEM, circuit-cutting, and QEC stages
"""

from __future__ import annotations

import heapq
import math
import random
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Tuple

from .interface import NativeConfig, NativeJobSpec, NativeNodeSpec, NativeStageTask, NativeSummary


@dataclass(order=True)
class _Event:
    at_s: float
    seq: int
    kind: str = field(compare=False)
    job_id: int = field(compare=False)
    task_idx: Optional[int] = field(default=None, compare=False)
    batch_entries: Tuple[Tuple[int, int], ...] = field(default_factory=tuple, compare=False)
    resource_name: str = field(default="", compare=False)


@dataclass
class _QueuedTask:
    job_id: int
    task_idx: int
    device: str
    enqueued_at: float
    seq: int


@dataclass
class _ResourceState:
    spec: NativeNodeSpec
    queue: List[_QueuedTask] = field(default_factory=list)
    devices_in_use: int = 0
    memory_in_use_gb: float = 0.0
    qubits_in_use: int = 0


class _Engine:
    def __init__(self, config: NativeConfig, jobs: List[NativeJobSpec]):
        self.config = config
        self.jobs = sorted(jobs, key=lambda j: (float(j.arrive_time_s), int(j.job_id)))
        self.jobs_by_id: Dict[int, NativeJobSpec] = {int(j.job_id): j for j in self.jobs}
        self.resources: Dict[str, _ResourceState] = {
            node.id: _ResourceState(spec=node) for node in self.config.graph.nodes
        }
        self.now = 0.0
        self._seq = 0
        self._evq: List[_Event] = []
        self._queued_seq = 0
        self.completed_jobs: set[int] = set()
        self.job_start_s: Dict[int, float] = {}
        self.job_end_s: Dict[int, float] = {}
        self.job_next_idx: Dict[int, int] = {}
        self.job_dqc_release_pending: Dict[int, bool] = {}
        self.task_bound_device: Dict[Tuple[int, int], str] = {}
        self.job_binding: Dict[Tuple[int, str], str] = {}
        self.job_skip_dqc: Dict[int, bool] = {}
        self.compilation_chain_hit: Dict[Tuple[int, int], bool] = {}
        self.stage_count: Dict[str, int] = {}
        self.batch_count: Dict[str, int] = {}
        self.device_busy_s: Dict[str, float] = {node.id: 0.0 for node in self.config.graph.nodes}
        stream = self.config.metadata.get("py_random_stream")
        self._py_random_stream = [float(x) for x in stream] if isinstance(stream, list) else []
        self._py_random_idx = 0
        self._rng = random.Random(int(self.config.sim.seed))
        self._dqc_reserved_qubits: Dict[str, Dict[int, int]] = self._init_dqc_reserved()
        self._dqc_cohort_start_s: Dict[str, Optional[float]] = {
            name: None for name in self._group_names("DQC")
        }
        self._dqc_partitions: Dict[str, List[Optional[int]]] = {}
        self._dqc_partition_sizes: Dict[str, List[int]] = {}
        self._qa_lambda = 0.0
        self._dqc_lambda = 0.0
        self._qa_last_t: Optional[float] = None
        self._dqc_last_t: Optional[float] = None
        self._init_dqc_partitions()

    def _next_seq(self) -> int:
        self._seq += 1
        return self._seq

    def _next_queue_seq(self) -> int:
        self._queued_seq += 1
        return self._queued_seq

    def _schedule_event(
        self,
        at_s: float,
        kind: str,
        job_id: int,
        task_idx: Optional[int] = None,
        *,
        batch_entries: Optional[Tuple[Tuple[int, int], ...]] = None,
        resource_name: str = "",
    ) -> None:
        heapq.heappush(
            self._evq,
            _Event(
                at_s=float(at_s),
                seq=self._next_seq(),
                kind=kind,
                job_id=int(job_id),
                task_idx=task_idx,
                batch_entries=batch_entries or (),
                resource_name=resource_name,
            ),
        )

    def _group_names(self, base: str) -> List[str]:
        return sorted([node.id for node in self.config.graph.nodes if node.base == base])

    def _init_dqc_reserved(self) -> Dict[str, Dict[int, int]]:
        out: Dict[str, Dict[int, int]] = {}
        for name in self._group_names("DQC"):
            out[name] = {}
        return out

    def _init_dqc_partitions(self) -> None:
        parts = max(1, int(self.config.sim.dqc_partition_count))
        for name in self._group_names("DQC"):
            spec = self.resources[name].spec
            if spec.qubits > 0:
                if int(self.config.sim.dqc_partition_qubits) > 0:
                    part_q = max(1, int(self.config.sim.dqc_partition_qubits))
                    sizes = [part_q for _ in range(parts)]
                else:
                    base_q = max(1, spec.qubits // parts)
                    sizes = [base_q for _ in range(parts)]
                    rem = max(0, spec.qubits - sum(sizes))
                    for idx in range(rem):
                        sizes[idx % parts] += 1
            else:
                sizes = [0 for _ in range(parts)]
            self._dqc_partitions[name] = [None for _ in range(parts)]
            self._dqc_partition_sizes[name] = sizes

    def _dqc_mode(self) -> str:
        mode = str(self.config.sim.dqc_allocation_mode).strip().lower()
        aliases = {
            "exclusive": "monolithic_exclusive",
            "monolithic": "monolithic_exclusive",
            "cohort": "monolithic_cohort",
            "gang": "monolithic_cohort",
            "batch_cohort": "monolithic_cohort",
            "multiprogrammed": "monolithic_multiprogramming",
            "multiprogramming": "monolithic_multiprogramming",
            "partitioned": "partitioned_exclusive",
        }
        mode = aliases.get(mode, mode)
        if mode not in (
            "monolithic_exclusive",
            "monolithic_cohort",
            "monolithic_multiprogramming",
            "partitioned_exclusive",
        ):
            raise ValueError(f"Unsupported DQC allocation mode '{self.config.sim.dqc_allocation_mode}'")
        return mode

    def _task(self, job_id: int, task_idx: int) -> NativeStageTask:
        return self.jobs_by_id[int(job_id)].tasks[int(task_idx)]

    def _edge_lookup(self) -> Dict[Tuple[str, str], Tuple[float, float]]:
        return {
            (edge.src, edge.dst): (float(edge.latency_s), float(edge.bandwidth_Bps))
            for edge in self.config.graph.edges
        }

    def _tx_duration(self, task: NativeStageTask) -> float:
        src = str(task.meta.get("route_src", ""))
        dst = str(task.meta.get("route_dst", ""))
        if not src or not dst:
            return max(0.0, float(task.duration_s))
        edge_lookup = self._edge_lookup()
        if (src, dst) in edge_lookup:
            lat_s, bw = edge_lookup[(src, dst)]
            return lat_s + (float(task.payload_bytes) / bw if bw > 0.0 else 0.0)
        # Simple Dijkstra over current graph edges using transfer time as weight.
        nodes = {node.id for node in self.config.graph.nodes}
        dist: Dict[str, float] = {name: math.inf for name in nodes}
        dist[src] = 0.0
        visited: set[str] = set()
        while True:
            cur = None
            cur_dist = math.inf
            for name, d in dist.items():
                if name in visited:
                    continue
                if d < cur_dist:
                    cur = name
                    cur_dist = d
            if cur is None or cur == dst:
                break
            visited.add(cur)
            for edge in self.config.graph.edges:
                if edge.src != cur:
                    continue
                lat_s, bw = edge_lookup[(edge.src, edge.dst)]
                weight = lat_s + (float(task.payload_bytes) / bw if bw > 0.0 else 0.0)
                cand = cur_dist + weight
                if cand < dist.get(edge.dst, math.inf):
                    dist[edge.dst] = cand
        return max(0.0, float(dist.get(dst, task.duration_s if task.duration_s > 0.0 else 0.0)))

    def _task_base(self, task: NativeStageTask) -> str:
        bind_base = str(task.meta.get("bind_base", "") or "")
        if bind_base:
            return bind_base
        spec = self.resources.get(task.device)
        return spec.spec.base if spec is not None else task.device

    def _base_load_for_resource(self, res: _ResourceState, base: str) -> float:
        if base in ("QA", "DQC"):
            return float(res.qubits_in_use)
        return float(res.devices_in_use)

    def _choose_runtime_device(self, job_id: int, task_idx: int) -> str:
        task = self._task(job_id, task_idx)
        base = self._task_base(task)
        choices = self._group_names(base)
        if len(choices) <= 1:
            return choices[0] if choices else task.device
        sticky = base in ("QA", "DQC", "QA_CTRL", "DQC_CTRL", "QEC_DEDICATED")
        key = (int(job_id), str(base))
        if sticky and key in self.job_binding and self.job_binding[key] in self.resources:
            return self.job_binding[key]
        chosen = min(
            choices,
            key=lambda name: (
                self._base_load_for_resource(self.resources[name], base),
                len(self.resources[name].queue),
                name,
            ),
        )
        if sticky:
            self.job_binding[key] = chosen
        return chosen

    def _enqueue_task(self, job_id: int, task_idx: int) -> None:
        task = self._task(job_id, task_idx)
        actual_device = self._choose_runtime_device(job_id, task_idx)
        self.task_bound_device[(int(job_id), int(task_idx))] = actual_device
        res = self.resources.get(actual_device)
        if res is None:
            raise ValueError(f"Unknown device '{actual_device}' in native fallback job {job_id}")
        self._note_arrival(task)
        res.queue.append(
            _QueuedTask(
                job_id=int(job_id),
                task_idx=int(task_idx),
                device=str(actual_device),
                enqueued_at=self.now,
                seq=self._next_queue_seq(),
            )
        )

    def _next_py_random(self) -> float:
        if self._py_random_idx < len(self._py_random_stream):
            out = float(self._py_random_stream[self._py_random_idx])
            self._py_random_idx += 1
            return out
        return float(self._rng.random())

    def _quality_should_skip_dqc(self, job: NativeJobSpec) -> bool:
        cfg = self.config.runtime.quality
        if not cfg.enabled:
            return False
        p1 = float(job.meta.get("qa_success_p", cfg.p1))
        p1 = max(1e-6, min(0.5, p1))
        reads = max(0, int(job.meta.get("qa_shots", 0)))
        if reads <= 0:
            return False
        p_success = 1.0 - (1.0 - p1) ** reads
        if str(cfg.mode).strip().lower() == "sample":
            return self._next_py_random() < p_success
        return p_success >= float(cfg.threshold)

    def _compilation_cache_hit(self, job_id: int, task: NativeStageTask) -> bool:
        chain_key = int(task.meta.get("compilation_chain_key", -1))
        key = (int(job_id), chain_key)
        if key in self.compilation_chain_hit:
            return self.compilation_chain_hit[key]
        cache_enabled = bool(self.config.runtime.compilation.cache_enabled)
        cache_hit_rate = float(self.config.runtime.compilation.cache_hit_rate)
        hit = cache_enabled and (self._next_py_random() < cache_hit_rate)
        self.compilation_chain_hit[key] = hit
        return hit

    def _remaining_tasks(self, job_id: int, task_idx: int) -> int:
        job = self.jobs_by_id[int(job_id)]
        return max(0, len(job.tasks) - int(task_idx))

    def _score(self, queued: _QueuedTask, res: _ResourceState) -> Tuple[float, float, int]:
        task = self._task(queued.job_id, queued.task_idx)
        age = max(0.0, self.now - float(queued.enqueued_at))
        name = self.config.policy.name.strip().lower()
        next_node = self._stage_next_node(queued)
        if name == "fifo":
            return (-queued.enqueued_at, -age, -queued.seq)
        if name == "timeout_batch":
            remaining = float(self._remaining_tasks(queued.job_id, queued.task_idx))
            return (age, remaining, -queued.seq)
        if name == "max_pressure":
            pressure = self._resource_load(task.device)
            if next_node is not None:
                pressure -= self._resource_load(next_node)
            return (pressure + 0.01 * age, age, -queued.seq)
        if name == "hoba":
            if res.spec.id.startswith("QA") or res.spec.id.startswith("DQC"):
                return (-float(task.duration_s) + 0.05 * age, age, -queued.seq)
            params = self._policy_params()
            qa_backlog = self._queue_plus_running("QA")
            dqc_backlog = self._queue_plus_running("DQC")
            w = float(params.get("w_other", 1.0))
            if qa_backlog < int(params.get("qa_min_backlog", 2)) and next_node in ("QA", "QA_CTRL"):
                w = float(params.get("w_feed_qa", 3.0))
            if dqc_backlog < int(params.get("dqc_min_backlog", 2)) and next_node in ("DQC", "DQC_CTRL"):
                w = max(w, float(params.get("w_feed_dqc", 3.0)))
            score = w / max(1e-9, (1.0 + 0.01 * age))
            return (score, age, -queued.seq)
        if name == "gmp":
            if res.spec.id.startswith("QA") or res.spec.id.startswith("DQC"):
                return (-queued.enqueued_at, age, -queued.seq)
            params = self._policy_params()
            size_penalty = float(params.get("size_weight", 0.05)) * float(task.duration_s)
            feed_bonus = 0.0
            if next_node in ("QA", "QA_CTRL") and self._queue_plus_running("QA") < int(params.get("qa_min_backlog", 1)):
                feed_bonus += float(params.get("feed_qa_bonus", 2.5))
            if next_node in ("DQC", "DQC_CTRL") and self._queue_plus_running("DQC") < int(params.get("dqc_min_backlog", 1)):
                feed_bonus += float(params.get("feed_dqc_bonus", 3.0))
            pressure = self._resource_load(task.device)
            if next_node is not None:
                pressure -= self._resource_load(next_node)
            aging = float(params.get("aging_weight", 0.02)) * age
            return (feed_bonus + pressure + aging - size_penalty, age, -queued.seq)
        return (-queued.enqueued_at, -age, -queued.seq)

    def _policy_params(self) -> Dict[str, object]:
        return dict(self.config.policy.params)

    def _update_lambda(self, now_t: float, last_t: Optional[float], lam: float) -> float:
        if last_t is None:
            return lam
        dt = max(1e-9, now_t - last_t)
        inst = 1.0 / dt
        a = float(self._policy_params().get("ewma_alpha", 0.2))
        return (1.0 - a) * lam + a * inst

    def _note_arrival(self, task: NativeStageTask) -> None:
        if task.stage == "QA_CTRL_PROGRAM":
            self._qa_lambda = self._update_lambda(self.now, self._qa_last_t, self._qa_lambda)
            self._qa_last_t = self.now
        elif task.stage == "DQC_CTRL_STAGE":
            self._dqc_lambda = self._update_lambda(self.now, self._dqc_last_t, self._dqc_lambda)
            self._dqc_last_t = self.now

    def _queue_plus_running(self, base: str) -> int:
        return sum(
            len(self.resources[name].queue) + int(self.resources[name].devices_in_use)
            for name in self._group_names(base)
            if name in self.resources
        )

    def _resource_load(self, name_or_base: str) -> float:
        if name_or_base in self.resources:
            res = self.resources[name_or_base]
            return self._base_load_for_resource(res, res.spec.base)
        return sum(self._resource_load(name) for name in self._group_names(name_or_base))

    def _stage_next_node(self, queued: _QueuedTask) -> Optional[str]:
        nxt = int(queued.task_idx) + 1
        job = self.jobs_by_id.get(int(queued.job_id))
        if job is None or nxt >= len(job.tasks):
            return None
        return self._task_base(job.tasks[nxt])

    def _argmin_batch_size(self, O: float, lam: float, W: float, b_max: int, q_len: int) -> int:
        upper = min(max(1, b_max), max(1, q_len))
        best_b = 1
        best_J = float("inf")
        for b in range(1, upper + 1):
            J = (O / b) + W * ((b - 1) / (2.0 * lam))
            if J < best_J:
                best_J = J
                best_b = b
        return best_b

    def _predicted_dqc_exec_s(self, queued: _QueuedTask) -> float:
        job = self.jobs_by_id.get(int(queued.job_id))
        if job is None:
            return 0.0
        for idx in range(int(queued.task_idx) + 1, len(job.tasks)):
            t = job.tasks[idx]
            if t.stage == "DQC":
                return float(t.duration_s)
        return 0.0

    def _cap_dqc_batch_members(self, members: List[_QueuedTask]) -> List[_QueuedTask]:
        params = self._policy_params()
        max_tasks = max(1, int(params.get("dqc_max_batch_tasks", 32)))
        max_total_exec = int(params.get("dqc_max_total_exec", 2_000_000))
        max_pred = params.get("dqc_max_batch_pred_time_s", 6.0)
        max_pred_s = None if max_pred is None else float(max_pred)
        chosen: List[_QueuedTask] = []
        total_exec = 0
        total_pred = 0.0
        for q in members:
            if len(chosen) >= max_tasks:
                break
            pred = self._predicted_dqc_exec_s(q)
            # approximate "exec count" from predicted seconds in the normalized path
            n_exec = max(1, int(round(pred * 1e6)))
            if chosen and (total_exec + n_exec) > max_total_exec:
                break
            if chosen and max_pred_s is not None and (total_pred + pred) > max_pred_s:
                break
            chosen.append(q)
            total_exec += n_exec
            total_pred += pred
        return chosen if len(chosen) > 1 else members[:1]

    def _pick_next_eligible(self, res: _ResourceState, eligible: List[_QueuedTask]) -> _QueuedTask:
        name = self.config.policy.name.strip().lower()
        if name in ("fifo", "timeout_batch", "abo"):
            return min(eligible, key=lambda q: (q.enqueued_at, q.seq))
        if name == "gmp":
            if res.spec.id.startswith("QA") or res.spec.id.startswith("DQC"):
                for q in sorted(eligible, key=lambda q: (q.enqueued_at, q.seq)):
                    t = self._task(q.job_id, q.task_idx)
                    if t.stage in ("QA_BATCH", "DQC_BATCH"):
                        return q
                return min(eligible, key=lambda q: (q.enqueued_at, q.seq))
        if name == "hoba":
            if res.spec.id.startswith("QA") or res.spec.id.startswith("DQC"):
                for q in sorted(eligible, key=lambda q: (q.enqueued_at, q.seq)):
                    t = self._task(q.job_id, q.task_idx)
                    if t.stage in ("QA_BATCH", "DQC_BATCH"):
                        return q
                k = 0.05
                return min(
                    eligible,
                    key=lambda q: (
                        float(self._task(q.job_id, q.task_idx).duration_s) - k * (self.now - q.enqueued_at),
                        q.enqueued_at,
                        q.seq,
                    ),
                )
        return max(eligible, key=lambda qt: self._score(qt, res))

    def _batch_cap(self, base: str) -> int:
        params = self._policy_params()
        if base == "QA_CTRL":
            return max(2, int(params.get("qa_max_batch_tasks", 16)))
        return max(2, int(params.get("dqc_max_batch_tasks", 32)))

    def _uses_controller_batching(self) -> bool:
        return self.config.policy.name.strip().lower() in ("timeout_batch", "hoba", "gmp", "abo")

    def _eligible_batch_members(self, res: _ResourceState, first: _QueuedTask) -> List[_QueuedTask]:
        if not self._uses_controller_batching():
            return [first]
        first_task = self._task(first.job_id, first.task_idx)
        first_base = self._task_base(first_task)
        if first_base not in ("QA_CTRL", "DQC_CTRL"):
            return [first]
        if first_task.stage not in ("QA_CTRL_PROGRAM", "DQC_CTRL_STAGE"):
            return [first]
        batchable: List[_QueuedTask] = []
        for queued in sorted(res.queue + [first], key=lambda q: (q.enqueued_at, q.seq)):
            task = self._task(queued.job_id, queued.task_idx)
            if task.stage != first_task.stage:
                continue
            if self._task_base(task) != first_base:
                continue
            if not self._fits(res, queued):
                continue
            batchable.append(queued)
        cap = self._batch_cap(first_base)
        if len(batchable) <= 1:
            return [first]
        params = self._policy_params()
        oldest_wait = max(0.0, self.now - min(q.enqueued_at for q in batchable))
        pname = self.config.policy.name.strip().lower()
        ordered = batchable[:]
        if first_base == "QA_CTRL":
            if pname == "timeout_batch":
                threshold = float(params.get("qa_max_wait_s", 0.010))
                if len(batchable) < cap and oldest_wait < threshold:
                    return [first]
                return ordered[:cap]
            elif pname in ("gmp", "hoba", "abo"):
                threshold = float(params.get("qa_hard_timeout_s", 0.020))
                if oldest_wait >= threshold:
                    return ordered[:cap]
                if pname == "gmp":
                    lam = max(float(params.get("lambda_floor", 1e-3)), self._qa_lambda)
                    O = max(1e-9, float(first_task.duration_s))
                    dqc_work = self._resource_load("DQC")
                    cpu_work = self._resource_load("CPU")
                    pressure_factor = 0.8 if dqc_work > cpu_work else 1.0
                    W = float(params.get("W_QA", 1.0)) * pressure_factor
                    b_star = self._argmin_batch_size(O, lam, W, cap, len(ordered))
                    return ordered[:b_star] if b_star > 1 else [first]
                if pname == "abo":
                    lam = max(float(params.get("lambda_floor", 1e-3)), self._qa_lambda)
                    O = max(1e-9, float(first_task.duration_s))
                    W = float(params.get("W_QA", 1.0))
                    b_star = self._argmin_batch_size(O, lam, W, cap, len(ordered))
                    return ordered[:b_star] if b_star > 1 else [first]
                return ordered[:cap]
        else:
            ordered = self._cap_dqc_batch_members(ordered)
            if pname == "timeout_batch":
                threshold = float(params.get("dqc_max_wait_s", 0.050))
                if len(ordered) < 2 and oldest_wait < threshold:
                    return [first]
                return ordered
            elif pname in ("gmp", "hoba", "abo"):
                threshold = float(params.get("dqc_hard_timeout_s", 0.200))
                if oldest_wait >= threshold:
                    return ordered
                if pname == "gmp":
                    lam = max(float(params.get("lambda_floor", 1e-3)), self._dqc_lambda)
                    O = max(1e-9, float(first_task.duration_s))
                    dqc_work = self._resource_load("DQC")
                    cpu_work = self._resource_load("CPU")
                    W = float(params.get("W_DQC", 1.0)) * (1.2 if dqc_work < 0.5 * cpu_work else 0.9)
                    b_star = self._argmin_batch_size(O, lam, W, len(ordered), len(ordered))
                    return ordered[:b_star] if b_star > 1 else [first]
                if pname == "abo":
                    lam = max(float(params.get("lambda_floor", 1e-3)), self._dqc_lambda)
                    O = max(1e-9, float(first_task.duration_s))
                    W = float(params.get("W_DQC", 1.0))
                    b_star = self._argmin_batch_size(O, lam, W, len(ordered), len(ordered))
                    return ordered[:b_star] if b_star > 1 else [first]
                return ordered
        return ordered[:cap]

    def _job_reserved_on_dqc(self, job_id: int, device: str) -> bool:
        reserved = self._dqc_reserved_qubits.setdefault(device, {})
        return int(job_id) in reserved

    def _can_start_dqc(self, res: _ResourceState, task: NativeStageTask, job_id: int) -> bool:
        device = res.spec.id
        reserved = self._dqc_reserved_qubits.setdefault(device, {})
        if self._job_reserved_on_dqc(job_id, device):
            return True
        mode = self._dqc_mode()
        qubits = max(0, int(task.qubits))
        total_qubits = max(0, int(res.spec.qubits))
        if mode == "monolithic_exclusive":
            return len(reserved) == 0 and (total_qubits <= 0 or qubits <= 0 or qubits <= total_qubits)
        if mode == "monolithic_cohort":
            if total_qubits <= 0 or qubits <= 0:
                if len(reserved) == 0:
                    return True
                cohort_start = self._dqc_cohort_start_s.get(device)
                return cohort_start is not None and abs(cohort_start - self.now) <= 1e-12
            used = sum(max(0, int(v)) for v in reserved.values())
            if len(reserved) == 0:
                return qubits <= total_qubits
            cohort_start = self._dqc_cohort_start_s.get(device)
            if cohort_start is None or abs(cohort_start - self.now) > 1e-12:
                return False
            return (used + qubits) <= total_qubits
        if mode == "monolithic_multiprogramming":
            if total_qubits <= 0 or qubits <= 0:
                return True
            used = sum(max(0, int(v)) for v in reserved.values())
            return (used + qubits) <= total_qubits
        parts = self._dqc_partitions.get(device, [])
        sizes = self._dqc_partition_sizes.get(device, [])
        for idx, owner in enumerate(parts):
            if owner is not None:
                continue
            cap = sizes[idx] if idx < len(sizes) else 0
            if cap <= 0 or qubits <= 0 or qubits <= cap:
                return True
        return False

    def _fits(self, res: _ResourceState, queued: _QueuedTask) -> bool:
        task = self._task(queued.job_id, queued.task_idx)
        wait_for = task.meta.get("wait_for_job_ids")
        if isinstance(wait_for, (list, tuple)):
            if any(int(jid) not in self.completed_jobs for jid in wait_for):
                return False
        base = self._task_base(task)
        if base == "DQC":
            return self._can_start_dqc(res, task, queued.job_id)
        if base in ("CPU", "GPU"):
            if res.devices_in_use >= max(1, int(res.spec.num_devices)):
                return False
            if res.spec.memory_gb > 0.0 and (res.memory_in_use_gb + float(task.mem_gb)) > float(res.spec.memory_gb):
                return False
            return True
        if base == "QA":
            if res.spec.qubits > 0:
                return (res.qubits_in_use + max(0, int(task.qubits))) <= int(res.spec.qubits)
            return res.devices_in_use < max(1, int(res.spec.num_devices))
        return res.devices_in_use < max(1, int(res.spec.num_devices))

    def _reserve_dqc(self, res: _ResourceState, task: NativeStageTask, job_id: int) -> None:
        device = res.spec.id
        reserved = self._dqc_reserved_qubits.setdefault(device, {})
        if int(job_id) in reserved:
            return
        mode = self._dqc_mode()
        qubits = max(0, int(task.qubits))
        reserved_was_empty = len(reserved) == 0
        if mode == "partitioned_exclusive":
            parts = self._dqc_partitions.setdefault(device, [])
            sizes = self._dqc_partition_sizes.get(device, [])
            chosen_idx = None
            for idx, owner in enumerate(parts):
                if owner is not None:
                    continue
                cap = sizes[idx] if idx < len(sizes) else 0
                if cap <= 0 or qubits <= 0 or qubits <= cap:
                    chosen_idx = idx
                    break
            if chosen_idx is None:
                raise RuntimeError(f"No free DQC partition available on {device} for job {job_id}")
            parts[chosen_idx] = int(job_id)
            reserved_q = sizes[chosen_idx] if chosen_idx < len(sizes) and sizes[chosen_idx] > 0 else qubits
            reserved[int(job_id)] = max(0, int(reserved_q))
        else:
            if mode == "monolithic_exclusive" and res.spec.qubits > 0:
                reserved[int(job_id)] = int(res.spec.qubits)
            else:
                reserved[int(job_id)] = qubits
            if mode == "monolithic_cohort" and reserved_was_empty:
                self._dqc_cohort_start_s[device] = self.now
        if res.spec.qubits > 0:
            res.qubits_in_use = sum(max(0, int(v)) for v in reserved.values())

    def _release_dqc(self, job_id: int, device: str) -> None:
        if device not in self.resources:
            return
        res = self.resources[device]
        reserved = self._dqc_reserved_qubits.setdefault(device, {})
        reserved.pop(int(job_id), None)
        if self._dqc_mode() == "partitioned_exclusive":
            parts = self._dqc_partitions.get(device, [])
            for idx, owner in enumerate(parts):
                if owner == int(job_id):
                    parts[idx] = None
        if len(reserved) == 0:
            self._dqc_cohort_start_s[device] = None
        if res.spec.qubits > 0:
            res.qubits_in_use = sum(max(0, int(v)) for v in reserved.values())

    def _start_task(self, res: _ResourceState, queued: _QueuedTask) -> None:
        task = self._task(queued.job_id, queued.task_idx)
        base = self._task_base(task)
        duration_s = self._tx_duration(task) if "route_src" in task.meta and "route_dst" in task.meta else max(
            0.0, float(task.duration_s)
        )
        if task.stage in ("COMPILATION_ANALYZE", "COMPILATION_ROUTE"):
            duration_s = max(0.0, float(task.meta.get("compilation_uncached_duration_s", duration_s)))
            if self._compilation_cache_hit(queued.job_id, task):
                duration_s *= float(self.config.runtime.compilation.cache_hit_factor)
        if base == "DQC":
            self._reserve_dqc(res, task, queued.job_id)
        res.devices_in_use += 1
        if base in ("CPU", "GPU"):
            res.memory_in_use_gb += float(task.mem_gb)
        elif base == "QA":
            if not (res.spec.qubits > 0 and max(0, int(task.qubits)) >= 0):
                pass
            elif task.qubits > 0:
                res.qubits_in_use += int(task.qubits)
        self.stage_count[task.stage] = self.stage_count.get(task.stage, 0) + 1
        self.device_busy_s[queued.device] = self.device_busy_s.get(queued.device, 0.0) + duration_s
        self._schedule_event(self.now + duration_s, "done", queued.job_id, queued.task_idx)

    def _start_batch(self, res: _ResourceState, members: List[_QueuedTask]) -> None:
        if not members:
            return
        first = members[0]
        task = self._task(first.job_id, first.task_idx)
        batch_stage = "QA_BATCH" if task.stage == "QA_CTRL_PROGRAM" else "DQC_BATCH"
        duration_s = max(max(0.0, float(self._task(q.job_id, q.task_idx).duration_s)) for q in members)
        res.devices_in_use += 1
        self.stage_count[batch_stage] = self.stage_count.get(batch_stage, 0) + 1
        self.batch_count[batch_stage] = self.batch_count.get(batch_stage, 0) + 1
        self.device_busy_s[resource_name] = self.device_busy_s.get(resource_name, 0.0) + duration_s
        entries = tuple((int(q.job_id), int(q.task_idx)) for q in members)
        self._schedule_event(
            self.now + duration_s,
            "batch_done",
            first.job_id,
            None,
            batch_entries=entries,
            resource_name=res.spec.id,
        )

    def _dispatch_all(self) -> None:
        progressed = True
        while progressed:
            progressed = False
            for name in sorted(self.resources):
                res = self.resources[name]
                if not res.queue:
                    continue
                eligible = [qt for qt in res.queue if self._fits(res, qt)]
                if not eligible:
                    continue
                best = self._pick_next_eligible(res, eligible)
                batch_members = self._eligible_batch_members(res, best)
                if len(batch_members) > 1:
                    for member in batch_members:
                        if member in res.queue:
                            res.queue.remove(member)
                    self._start_batch(res, batch_members)
                else:
                    res.queue.remove(best)
                    self._start_task(res, best)
                progressed = True

    def _free_task_capacity(self, job_id: int, task_idx: int, task: NativeStageTask) -> None:
        actual_device = self.task_bound_device.get((int(job_id), int(task_idx)), task.device)
        res = self.resources[actual_device]
        base = self._task_base(task)
        res.devices_in_use = max(0, res.devices_in_use - 1)
        if base in ("CPU", "GPU"):
            res.memory_in_use_gb = max(0.0, res.memory_in_use_gb - float(task.mem_gb))
        elif base == "QA" and res.spec.qubits > 0:
            res.qubits_in_use = max(0, res.qubits_in_use - max(0, int(task.qubits)))

    def _handle_done(self, job_id: int, task_idx: int) -> None:
        job = self.jobs_by_id[int(job_id)]
        task = job.tasks[int(task_idx)]
        self._free_task_capacity(int(job_id), int(task_idx), task)
        if task.stage == "COMPILATION_IR_TX":
            chain_key = int(task.meta.get("compilation_chain_key", -1))
            hit = self.compilation_chain_hit.get((int(job_id), chain_key), False)
            job.meta["compilation_runs"] = int(job.meta.get("compilation_runs", 0)) + 1
            if hit:
                job.meta["compilation_cache_hits"] = int(job.meta.get("compilation_cache_hits", 0)) + 1
            job.meta["compilation_cache_hit"] = bool(hit)
        if task.stage == "RECV_QA":
            self.job_skip_dqc[int(job_id)] = self._quality_should_skip_dqc(job)
        next_idx = int(task_idx) + 1
        while next_idx < len(job.tasks):
            next_stage = job.tasks[next_idx].stage
            if self.job_skip_dqc.get(int(job_id), False) and next_stage in (
                "TRANSFORM",
                "SEND_DQC",
                "DQC_CTRL_STAGE",
                "DQC",
                "DQC_CTRL_READOUT",
                "RECV_DQC",
            ):
                next_idx += 1
                continue
            break
        next_stage = job.tasks[next_idx].stage if next_idx < len(job.tasks) else None

        if task.stage == "DQC":
            if next_stage == "DQC_CTRL_READOUT" or (isinstance(next_stage, str) and next_stage.startswith("QEC_")):
                self.job_dqc_release_pending[int(job_id)] = True
            else:
                self._release_dqc(int(job_id), self.task_bound_device.get((int(job_id), int(task_idx)), task.device))
        elif task.stage == "DQC_CTRL_READOUT" and self.job_dqc_release_pending.pop(int(job_id), False):
            dqc_tasks = [t for t in job.tasks if t.stage == "DQC"]
            last_idx = max((idx for idx, t in enumerate(job.tasks) if t.stage == "DQC"), default=-1)
            dqc_device = self.task_bound_device.get((int(job_id), last_idx), "") if last_idx >= 0 else ""
            if not dqc_device:
                dqc_device = _first_or_none(self._group_names("DQC"))
            if dqc_device:
                self._release_dqc(int(job_id), dqc_device)

        if next_idx < len(job.tasks):
            self.job_next_idx[int(job_id)] = next_idx
            self._enqueue_task(int(job_id), next_idx)
        else:
            if self.job_dqc_release_pending.pop(int(job_id), False):
                last_idx = max((idx for idx, t in enumerate(job.tasks) if t.stage == "DQC"), default=-1)
                dqc_device = self.task_bound_device.get((int(job_id), last_idx), "") if last_idx >= 0 else ""
                if not dqc_device:
                    dqc_device = _first_or_none(self._group_names("DQC"))
                if dqc_device:
                    self._release_dqc(int(job_id), dqc_device)
            self.completed_jobs.add(int(job_id))
            self.job_end_s[int(job_id)] = float(self.now)

    def _handle_batch_done(self, entries: Tuple[Tuple[int, int], ...], resource_name: str) -> None:
        if resource_name in self.resources:
            res = self.resources[resource_name]
            res.devices_in_use = max(0, res.devices_in_use - 1)
        for job_id, task_idx in entries:
            next_idx = int(task_idx) + 1
            job = self.jobs_by_id[int(job_id)]
            if next_idx < len(job.tasks):
                self.job_next_idx[int(job_id)] = next_idx
                self._enqueue_task(int(job_id), next_idx)
            else:
                self.completed_jobs.add(int(job_id))
                self.job_end_s[int(job_id)] = float(self.now)

    def run(self) -> NativeSummary:
        for job in self.jobs:
            self._schedule_event(max(0.0, float(job.arrive_time_s)), "arrival", int(job.job_id), 0)

        while self._evq:
            ev = heapq.heappop(self._evq)
            self.now = float(ev.at_s)
            if ev.kind == "arrival":
                self.job_start_s.setdefault(int(ev.job_id), float(self.now))
                self.job_next_idx[int(ev.job_id)] = 0
                self._enqueue_task(int(ev.job_id), 0)
            elif ev.kind == "done":
                if ev.task_idx is None:
                    raise RuntimeError("Done event missing task_idx")
                self._handle_done(int(ev.job_id), int(ev.task_idx))
            elif ev.kind == "batch_done":
                self._handle_batch_done(ev.batch_entries, ev.resource_name)
            else:
                raise RuntimeError(f"Unknown event kind '{ev.kind}'")
            self._dispatch_all()

        total_time_s = max(0.0, float(self.now))
        jobs_completed = len(self.completed_jobs)
        throughput = (jobs_completed / total_time_s) if total_time_s > 0.0 else 0.0
        makespans = sorted(
            max(0.0, end_s - self.job_start_s.get(job_id, 0.0))
            for job_id, end_s in self.job_end_s.items()
            if job_id in self.completed_jobs
        )
        makespan_mean_s = (sum(makespans) / len(makespans)) if makespans else 0.0
        if makespans:
            p95_idx = int(math.floor(0.95 * (len(makespans) - 1)))
            makespan_p95_s = makespans[p95_idx]
        else:
            makespan_p95_s = 0.0
        notes = [
            "python_fallback",
            "phase_8_native_skeleton_semantics",
            "event_driven_pre_normalized_tasks",
            "route_aware_transfers",
            "controller_batch_events",
            f"dqc_mode={self._dqc_mode()}",
            f"policy={self.config.policy.name}",
            f"compilation={int(bool(self.config.runtime.compilation.enabled))}",
            f"qem={int(bool(self.config.runtime.qem.enabled))}",
            f"cutting={int(bool(self.config.runtime.cutting.enabled))}",
            f"qec={int(bool(self.config.runtime.qec.enabled))}",
            f"arrival={self.config.runtime.arrival.mode or 'static'}",
            f"quality={int(bool(self.config.runtime.quality.enabled))}",
            f"planning={int(bool(self.config.runtime.planning.enabled))}",
        ]
        return NativeSummary(
            engine="python_fallback",
            schema_version=self.config.schema_version,
            jobs_submitted=len(self.jobs),
            jobs_completed=jobs_completed,
            total_time_s=total_time_s,
            throughput_jobs_per_s=throughput,
            makespan_mean_s=makespan_mean_s,
            makespan_p95_s=makespan_p95_s,
            policy=self.config.policy.name,
            notes=tuple(notes),
            stage_count=self.stage_count,
            batch_count=self.batch_count,
            device_busy_s=self.device_busy_s,
        )


def _first_or_none(items: List[str]) -> Optional[str]:
    return items[0] if items else None


def simulate_once(config: NativeConfig, jobs: List[NativeJobSpec]) -> NativeSummary:
    engine = _Engine(config, jobs)
    return engine.run()


__all__ = ["simulate_once"]
