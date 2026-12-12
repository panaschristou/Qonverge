"""Scheduling policies for the event-driven HCU simulator."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Optional, TYPE_CHECKING

from hybridqc.simulator.workloads.spec import JobSpec, Stage

if TYPE_CHECKING:
    from hybridqc.simulator.engine.step_sim import HCUSim, Resource, Task


class PolicyBase:
    name: str = "base"

    def choose_device_for_classical(self, job: JobSpec, stage: Stage) -> str:
        if job.classical_devices and stage in job.classical_devices:
            return job.classical_devices[stage]
        return "CPU"

    def pick_next_task(
        self, res: "Resource", now: float, sim: "HCUSim"
    ) -> Optional["Task"]:
        return res.queue.pop(0) if res.queue else None

    def maybe_form_batches(self, sim: "HCUSim") -> None:
        return

    def on_enqueue(self, task: "Task", sim: "HCUSim") -> None:
        return


class FIFO(PolicyBase):
    name = "fifo"


class SQF(PolicyBase):
    name = "sqf"

    def pick_next_task(
        self, res: "Resource", now: float, sim: "HCUSim"
    ) -> Optional["Task"]:
        if not res.queue:
            return None
        if res.name in ("QA", "DQC", "QA_CTRL", "DQC_CTRL"):
            idx = min(range(len(res.queue)), key=lambda i: res.queue[i].duration_s)
            return res.queue.pop(idx)
        return res.queue.pop(0)


@dataclass
class TimeoutBatchCfg:
    qa_enable: bool = True
    qa_max_batch_tasks: int = 16
    qa_max_wait_s: float = 0.010

    dqc_enable: bool = True
    dqc_max_batch_tasks: int = 32
    dqc_max_wait_s: float = 0.050
    dqc_max_total_exec: Optional[int] = 2_000_000


class TimeoutBatching(PolicyBase):
    name = "timeout_batch"

    def __init__(self, cfg: TimeoutBatchCfg):
        self.cfg = cfg

    def maybe_form_batches(self, sim: "HCUSim") -> None:
        if self.cfg.qa_enable and sim.resources["QA_CTRL"].available():
            sim._form_qa_batch_timeout(
                self.cfg.qa_max_batch_tasks, self.cfg.qa_max_wait_s
            )
        if self.cfg.dqc_enable and sim.resources["DQC_CTRL"].available():
            sim._form_dqc_batch_timeout(
                self.cfg.dqc_max_batch_tasks,
                self.cfg.dqc_max_wait_s,
                self.cfg.dqc_max_total_exec,
            )


@dataclass
class ABOConfig:
    ewma_alpha: float = 0.2
    lambda_floor: float = 1e-3
    W_QA: float = 1.0
    W_DQC: float = 1.0

    qa_max_batch_tasks: int = 16
    dqc_max_batch_tasks: int = 32
    dqc_max_total_exec: int = 2_000_000
    dqc_max_batch_locked_s: Optional[float] = 5.0

    qa_hard_timeout_s: float = 0.020
    dqc_hard_timeout_s: float = 0.200


class ABO(PolicyBase):
    name = "abo"

    def __init__(self, cfg: ABOConfig):
        self.cfg = cfg
        self._qa_last_arrival_t: Optional[float] = None
        self._dqc_last_arrival_t: Optional[float] = None
        self._qa_lambda: float = 0.0
        self._dqc_lambda: float = 0.0

    def on_enqueue(self, task: "Task", sim: "HCUSim") -> None:
        if task.stage == "QA_CTRL_PROGRAM":
            self._qa_lambda = self._update_lambda(
                task.enqueued_at, self._qa_last_arrival_t, self._qa_lambda
            )
            self._qa_last_arrival_t = task.enqueued_at
        elif task.stage == "DQC_CTRL_STAGE":
            self._dqc_lambda = self._update_lambda(
                task.enqueued_at, self._dqc_last_arrival_t, self._dqc_lambda
            )
            self._dqc_last_arrival_t = task.enqueued_at

    def maybe_form_batches(self, sim: "HCUSim") -> None:
        if sim.resources["QA_CTRL"].available():
            self._form_qa(sim)
        if sim.resources["DQC_CTRL"].available():
            self._form_dqc(sim)

    def _update_lambda(self, t: float, last_t: Optional[float], lam: float) -> float:
        if last_t is None:
            return lam
        dt = max(1e-9, t - last_t)
        inst = 1.0 / dt
        a = self.cfg.ewma_alpha
        return (1.0 - a) * lam + a * inst

    def _form_qa(self, sim: "HCUSim") -> None:
        qa_res = sim.resources["QA_CTRL"]
        qa_tasks = [t for t in qa_res.queue if t.stage == "QA_CTRL_PROGRAM"]
        if len(qa_tasks) <= 1:
            return

        if sim._oldest_wait_s(qa_res) >= self.cfg.qa_hard_timeout_s:
            qa_tasks.sort(key=lambda t: t.enqueued_at)
            sim._commit_qa_batch(qa_tasks[: self.cfg.qa_max_batch_tasks])
            return

        lam = max(self.cfg.lambda_floor, self._qa_lambda)
        O = sim.qa_model.program_us * 1e-6
        W = self.cfg.W_QA
        b_star = self._argmin_batch_size(O, lam, W, self.cfg.qa_max_batch_tasks, len(qa_tasks))

        qa_tasks.sort(key=lambda t: t.enqueued_at)
        sim._commit_qa_batch(qa_tasks[:b_star])

    def _form_dqc(self, sim: "HCUSim") -> None:
        dqc_res = sim.resources["DQC_CTRL"]
        dqc_tasks = [t for t in dqc_res.queue if t.stage == "DQC_CTRL_STAGE"]
        if len(dqc_tasks) <= 1:
            return

        if sim._oldest_wait_s(dqc_res) >= self.cfg.dqc_hard_timeout_s:
            dqc_tasks.sort(key=lambda t: t.enqueued_at)
            selected = self._cap_dqc(dqc_tasks, sim)
            if len(selected) > 1:
                sim._commit_dqc_batch(selected)
            return

        lam = max(self.cfg.lambda_floor, self._dqc_lambda)
        O = sim.dqc_model.subjob_overhead_s
        W = self.cfg.W_DQC
        b_star = self._argmin_batch_size(O, lam, W, self.cfg.dqc_max_batch_tasks, len(dqc_tasks))

        dqc_tasks.sort(key=lambda t: t.enqueued_at)
        selected = self._cap_dqc(dqc_tasks[:b_star], sim)
        if len(selected) > 1:
            sim._commit_dqc_batch(selected)

    def _cap_dqc(self, tasks: list["Task"], sim: "HCUSim") -> list["Task"]:
        selected: list["Task"] = []
        total_exec = 0
        total_locked = 0.0
        for t in tasks:
            j = t.job
            if j is None:
                continue
            n_exec = j.dqc_num_circuits * j.dqc_shots
            if total_exec + n_exec > self.cfg.dqc_max_total_exec:
                break
            pred = sim._job_predicted_dqc_time(j)
            if (
                self.cfg.dqc_max_batch_locked_s is not None
                and (total_locked + pred) > self.cfg.dqc_max_batch_locked_s
            ):
                break
            selected.append(t)
            total_exec += n_exec
            total_locked += pred
        return selected

    def _argmin_batch_size(
        self, O: float, lam: float, W: float, b_max: int, q_len: int
    ) -> int:
        upper = max(1, min(b_max, q_len))
        best_b = 1
        best_J = float("inf")
        for b in range(1, upper + 1):
            J = (O / b) + W * ((b - 1) / (2.0 * lam))
            if J < best_J:
                best_J = J
                best_b = b
        return best_b


@dataclass
class QpuBurstCfg:
    q_total: int = 120
    guard_spacing: float = 2.0
    embed_overhead: float = 1.5
    tts_target_s: float = 0.0
    min_batch_jobs: int = 4
    fill_threshold: float = 0.9
    max_batch_tasks: int = 64
    max_total_exec: int = 2_000_000
    max_batch_locked_s: Optional[float] = None
    qa_max_batch_tasks: int = 16
    qa_max_wait_s: float = 0.005
    burst_slack_margin_s: float = 0.0
    burst_open_s: float = 0.0


class QpuBurst(PolicyBase):
    name = "qpu_burst"

    def __init__(self, cfg: QpuBurstCfg):
        self.cfg = cfg

    def maybe_form_batches(self, sim: "HCUSim") -> None:
        if sim.resources["QA_CTRL"].available():
            sim._form_qa_batch_timeout(self.cfg.qa_max_batch_tasks, self.cfg.qa_max_wait_s)
        if sim.resources["DQC_CTRL"].available():
            sim._form_dqc_batch_burst(self.cfg)


@dataclass
class PlannedGMPCfg:
    aging_weight: float = 0.02
    size_weight: float = 0.05

    qa_min_backlog: int = 1
    dqc_min_backlog: int = 1

    feed_next_dqc_bonus: float = 6.0
    feed_qa_bonus: float = 2.0
    feed_dqc_bonus: float = 2.0

    qa_enable_batching: bool = True
    qa_max_batch_tasks: int = 16
    qa_max_wait_s: float = 0.010

    dqc_allow_fallback_if_unready: bool = True
    dqc_unready_patience_s: float = 0.050
    dqc_fallback_max_tasks: int = 32
    dqc_max_total_exec: int = 2_000_000
    dqc_max_batch_locked_s: Optional[float] = None


class PlannedGMPPolicy(PolicyBase):
    name = "planned_gmp"

    def __init__(self, dqc_plan: list[list[int]], cfg: PlannedGMPCfg):
        self.cfg = cfg
        self._plan: list[list[int]] = [list(b) for b in dqc_plan]
        self._plan_idx = 0
        self._job_to_batch: dict[int, int] = {}
        for idx, batch in enumerate(self._plan):
            for jid in batch:
                self._job_to_batch[jid] = idx
        self._dqc_idle_since: Optional[float] = None

    def pick_next_task(
        self, res: "Resource", now: float, sim: "HCUSim"
    ) -> Optional["Task"]:
        if not res.queue:
            return None

        if res.name in ("QA", "DQC", "QA_CTRL", "DQC_CTRL"):
            for i, t in enumerate(res.queue):
                if t.stage in ("QA_BATCH", "DQC_BATCH"):
                    return res.queue.pop(i)
            return res.queue.pop(0)

        idx = max(range(len(res.queue)), key=lambda i: self._host_score(res.queue[i], sim, now))
        return res.queue.pop(idx)

    def maybe_form_batches(self, sim: "HCUSim") -> None:
        if sim.resources["DQC_CTRL"].available():
            self._maybe_run_next_planned_dqc_batch(sim)

        if self.cfg.qa_enable_batching and sim.resources["QA_CTRL"].available():
            sim._form_qa_batch_timeout(self.cfg.qa_max_batch_tasks, self.cfg.qa_max_wait_s)

    def _current_batch(self) -> Optional[list[int]]:
        self._advance_plan()
        if self._plan_idx >= len(self._plan):
            return None
        return self._plan[self._plan_idx]

    def _advance_plan(self) -> None:
        while self._plan_idx < len(self._plan) and not self._plan[self._plan_idx]:
            self._plan_idx += 1

    def _dqc_queue_jobs(self, sim: "HCUSim") -> dict[int, "Task"]:
        out: dict[int, "Task"] = {}
        for t in sim.resources["DQC_CTRL"].queue:
            if t.stage == "DQC_CTRL_STAGE" and t.job is not None:
                out[t.job.job_id] = t
        return out

    def _mark_jobs_done(self, job_ids: list[int]) -> None:
        for jid in job_ids:
            idx = self._job_to_batch.pop(jid, None)
            if idx is None:
                continue
            if jid in self._plan[idx]:
                self._plan[idx].remove(jid)
        self._advance_plan()

    def _maybe_run_next_planned_dqc_batch(self, sim: "HCUSim") -> None:
        batch_ids = self._current_batch()
        if batch_ids is None:
            return

        dqc_res = sim.resources["DQC_CTRL"]
        if any(t.stage == "DQC_BATCH" for t in dqc_res.queue):
            return

        available = self._dqc_queue_jobs(sim)
        if all(jid in available for jid in batch_ids):
            tasks = [available[jid] for jid in batch_ids]
            sim._commit_dqc_batch(tasks)
            self._mark_jobs_done(batch_ids)
            self._dqc_idle_since = None
            return

        if self._dqc_idle_since is None:
            self._dqc_idle_since = sim.now

        if (
            self.cfg.dqc_allow_fallback_if_unready
            and (sim.now - self._dqc_idle_since) >= self.cfg.dqc_unready_patience_s
        ):
            fallback = self._select_fallback_dqc_tasks(sim, available)
            if len(fallback) > 1:
                sim._commit_dqc_batch(fallback)
                self._mark_jobs_done([t.job.job_id for t in fallback if t.job is not None])
                self._dqc_idle_since = None

    def _select_fallback_dqc_tasks(
        self, sim: "HCUSim", available: dict[int, "Task"]
    ) -> list["Task"]:
        tasks = list(available.values())
        tasks.sort(
            key=lambda t: (
                self._job_to_batch.get(t.job.job_id, 999),
                -sim._job_predicted_dqc_time(t.job),
                t.enqueued_at,
            )
        )
        capped = self._cap_dqc(tasks[: self.cfg.dqc_fallback_max_tasks], sim)
        return capped

    def _cap_dqc(self, tasks: list["Task"], sim: "HCUSim") -> list["Task"]:
        selected: list["Task"] = []
        total_exec = 0
        total_locked = 0.0
        for t in tasks:
            j = t.job
            if j is None:
                continue
            n_exec = sim._job_exec(j)
            if total_exec + n_exec > self.cfg.dqc_max_total_exec:
                break
            pred = sim._job_predicted_dqc_time(j)
            if (
                self.cfg.dqc_max_batch_locked_s is not None
                and (total_locked + pred) > self.cfg.dqc_max_batch_locked_s
            ):
                break
            selected.append(t)
            total_exec += n_exec
            total_locked += pred
        return selected

    def _host_score(self, task: "Task", sim: "HCUSim", now: float) -> float:
        age = max(0.0, now - task.enqueued_at)
        aging = self.cfg.aging_weight * age
        size_penalty = self.cfg.size_weight * task.duration_s

        qa_backlog = sim.queue_plus_running("QA")
        dqc_backlog = sim.queue_plus_running("DQC")

        feed_bonus = 0.0
        next_node = sim.stage_next_node(task)
        if next_node in ("QA", "QA_CTRL") and qa_backlog < self.cfg.qa_min_backlog:
            feed_bonus += self.cfg.feed_qa_bonus
        if next_node in ("DQC", "DQC_CTRL") and dqc_backlog < self.cfg.dqc_min_backlog:
            feed_bonus += self.cfg.feed_dqc_bonus

        next_batch = self._current_batch()
        next_bonus = 0.0
        if next_batch is not None and task.job is not None:
            if task.job.job_id in set(next_batch):
                if task.stage in ("TRANSFORM", "SEND_DQC"):
                    next_bonus += self.cfg.feed_next_dqc_bonus
                elif task.stage == "MID":
                    next_bonus += 0.5 * self.cfg.feed_next_dqc_bonus

        next_node = sim.stage_next_node(task)
        pressure = 0.0
        if next_node is not None:
            pressure = sim.node_workload(task.device) - sim.node_workload(next_node)

        return next_bonus + feed_bonus + pressure + aging - size_penalty


@dataclass
class HOBAConfig:
    qa_min_backlog: int = 2
    dqc_min_backlog: int = 2

    qa_lambda: float = 1.0
    dqc_mu: float = 1.0

    qa_max_batch_tasks: int = 16
    dqc_max_batch_tasks: int = 32
    dqc_max_total_exec: int = 2_000_000
    dqc_max_batch_locked_s: Optional[float] = None

    dqc_alpha_age: float = 1.0
    dqc_beta_size: float = 0.1

    decision_quantum_s: float = 0.002

    qa_hard_timeout_s: float = 0.020
    dqc_hard_timeout_s: float = 0.200

    w_feed_qa: float = 3.0
    w_feed_dqc: float = 3.0
    w_other: float = 1.0


class HOBA(PolicyBase):
    name = "hoba"

    def __init__(self, cfg: HOBAConfig):
        self.cfg = cfg

    def pick_next_task(
        self, res: "Resource", now: float, sim: "HCUSim"
    ) -> Optional["Task"]:
        if not res.queue:
            return None

        if res.name in ("QA", "DQC", "QA_CTRL", "DQC_CTRL"):
            for i, t in enumerate(res.queue):
                if t.stage in ("QA_BATCH", "DQC_BATCH"):
                    return res.queue.pop(i)

            k = 0.05
            idx = min(
                range(len(res.queue)),
                key=lambda i: (
                    res.queue[i].duration_s - k * (now - res.queue[i].enqueued_at)
                ),
            )
            return res.queue.pop(idx)

        qa_backlog = len(sim.resources["QA"].queue) + sim.resources["QA"].in_use
        dqc_backlog = len(sim.resources["DQC"].queue) + sim.resources["DQC"].in_use

        def weight(task: "Task") -> float:
            next_node = sim.stage_next_node(task)
            feeds_qa = next_node in ("QA", "QA_CTRL")
            feeds_dqc = next_node in ("DQC", "DQC_CTRL")

            w = self.cfg.w_other
            if qa_backlog < self.cfg.qa_min_backlog and feeds_qa:
                w = self.cfg.w_feed_qa
            if dqc_backlog < self.cfg.dqc_min_backlog and feeds_dqc:
                w = max(w, self.cfg.w_feed_dqc)

            age = now - task.enqueued_at
            return w / max(1e-9, (1.0 + 0.01 * age))

        idx = max(
            range(len(res.queue)),
            key=lambda i: (weight(res.queue[i]), -res.queue[i].enqueued_at),
        )
        return res.queue.pop(idx)

    def maybe_form_batches(self, sim: "HCUSim") -> None:
        if sim.resources["QA_CTRL"].available():
            sim._form_qa_batch_hoba(self.cfg)

        if sim.resources["DQC_CTRL"].available():
            sim._form_dqc_batch_hoba(self.cfg)


class PolicyFactory:
    @staticmethod
    def make(policy_name: str, **kwargs) -> PolicyBase:
        policy_name = policy_name.lower()
        if policy_name == "fifo":
            return FIFO()
        if policy_name == "sqf":
            return SQF()
        if policy_name in ("timeout_batch", "timeout", "batch_timeout"):
            cfg = kwargs.get("cfg", TimeoutBatchCfg())
            return TimeoutBatching(cfg)
        if policy_name == "hoba":
            cfg = kwargs.get("cfg", HOBAConfig())
            return HOBA(cfg)
        if policy_name == "abo":
            cfg = kwargs.get("cfg", ABOConfig())
            return ABO(cfg)
        if policy_name in ("qpu_burst", "burst", "brq"):
            cfg = kwargs.get("cfg", QpuBurstCfg())
            return QpuBurst(cfg)
        if policy_name in ("planned_gmp", "planned"):
            cfg = kwargs.get("cfg", PlannedGMPCfg())
            plan = kwargs.get("plan", [])
            return PlannedGMPPolicy(plan, cfg)
        raise ValueError(f"Unknown policy_name={policy_name}")


__all__ = [
    "FIFO",
    "HOBA",
    "HOBAConfig",
    "ABO",
    "ABOConfig",
    "PolicyBase",
    "PolicyFactory",
    "PlannedGMPCfg",
    "PlannedGMPPolicy",
    "QpuBurst",
    "QpuBurstCfg",
    "SQF",
    "TimeoutBatchCfg",
    "TimeoutBatching",
]
