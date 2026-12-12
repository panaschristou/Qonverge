"""Batching policies used by the graph simulator."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Optional

from hybridqc.simulator.workloads.spec import JobSpec, Stage


class PolicyBase:
    name: str = "base"

    def on_enqueue(self, task, sim) -> None:
        return

    def maybe_form_batches(self, sim) -> None:
        return

    def pick_next_task(self, res, now: float, sim):
        return res.queue.pop(0) if res.queue else None

    def choose_device_for_classical(self, job: JobSpec, stage: Stage, sim):
        if job.classical_devices and stage in job.classical_devices:
            return job.classical_devices[stage]
        return "CPU"


@dataclass
class TimeoutBatchCfg:
    qa_enable: bool = True
    qa_max_batch_tasks: int = 16
    qa_max_wait_s: float = 0.010

    dqc_enable: bool = True
    dqc_max_batch_tasks: int = 32
    dqc_max_wait_s: float = 0.050

    dqc_max_total_exec: int = 2_000_000
    dqc_max_batch_pred_time_s: Optional[float] = 6.0


class TimeoutBatchPolicy(PolicyBase):
    name = "timeout_batch"

    def __init__(self, cfg: TimeoutBatchCfg):
        self.cfg = cfg

    def maybe_form_batches(self, sim) -> None:
        if self.cfg.qa_enable:
            for res in sim.group_resources("QA_CTRL"):
                self._maybe_batch_qa(sim, res)
        if self.cfg.dqc_enable:
            for res in sim.group_resources("DQC_CTRL"):
                self._maybe_batch_dqc(sim, res)

    def _maybe_batch_qa(self, sim, qa_res) -> None:
        if any(t.stage == "QA_BATCH" for t in qa_res.queue):
            return
        qa_tasks = [t for t in qa_res.queue if t.stage == "QA_CTRL_PROGRAM"]
        if len(qa_tasks) <= 1:
            return
        oldest_wait = sim._oldest_wait_for_resource(qa_res)
        if len(qa_tasks) < self.cfg.qa_max_batch_tasks and oldest_wait < self.cfg.qa_max_wait_s:
            return
        sim.commit_qa_batch(qa_tasks[: self.cfg.qa_max_batch_tasks])

    def _maybe_batch_dqc(self, sim, dqc_res) -> None:
        if any(t.stage == "DQC_BATCH" for t in dqc_res.queue):
            return
        dqc_tasks = [t for t in dqc_res.queue if t.stage == "DQC_CTRL_STAGE"]
        if len(dqc_tasks) <= 1:
            return
        oldest_wait = sim._oldest_wait_for_resource(dqc_res)
        if len(dqc_tasks) < self.cfg.dqc_max_batch_tasks and oldest_wait < self.cfg.dqc_max_wait_s:
            return
        chosen = sim.cap_dqc_tasks(dqc_tasks[: self.cfg.dqc_max_batch_tasks], self.cfg)
        if len(chosen) > 1:
            sim.commit_dqc_batch(chosen)


@dataclass
class GMPCfg:
    aging_weight: float = 0.02
    size_weight: float = 0.05
    feed_qa_bonus: float = 2.5
    feed_dqc_bonus: float = 3.0
    qa_min_backlog: int = 1
    dqc_min_backlog: int = 1
    qa_max_batch_tasks: int = 16
    dqc_max_batch_tasks: int = 32
    dqc_max_total_exec: int = 2_000_000
    dqc_max_batch_pred_time_s: Optional[float] = 6.0
    qa_hard_timeout_s: float = 0.020
    dqc_hard_timeout_s: float = 0.200
    ewma_alpha: float = 0.2
    lambda_floor: float = 1e-3
    W_QA: float = 1.0
    W_DQC: float = 1.0


class GMPPolicy(PolicyBase):
    name = "gmp"

    def __init__(self, cfg: GMPCfg):
        self.cfg = cfg
        self._qa_lambda = 0.0
        self._dqc_lambda = 0.0
        self._qa_last_t: Optional[float] = None
        self._dqc_last_t: Optional[float] = None

    def on_enqueue(self, task, sim) -> None:
        if task.stage == "QA_CTRL_PROGRAM":
            self._qa_lambda = self._ewma_lambda(task.enqueued_at, self._qa_last_t, self._qa_lambda)
            self._qa_last_t = task.enqueued_at
        elif task.stage == "DQC_CTRL_STAGE":
            self._dqc_lambda = self._ewma_lambda(task.enqueued_at, self._dqc_last_t, self._dqc_lambda)
            self._dqc_last_t = task.enqueued_at

    def maybe_form_batches(self, sim) -> None:
        for res in sim.group_resources("QA_CTRL"):
            self._maybe_batch_qa(sim, res)
        for res in sim.group_resources("DQC_CTRL"):
            self._maybe_batch_dqc(sim, res)

    def pick_next_task(self, res, now: float, sim):
        if not res.queue:
            return None
        if res.name in ("QA", "DQC", "QA_CTRL", "DQC_CTRL"):
            for i, t in enumerate(res.queue):
                if t.stage in ("QA_BATCH", "DQC_BATCH"):
                    return res.queue.pop(i)
            return res.queue.pop(0)
        idx = max(range(len(res.queue)), key=lambda i: self._cpu_gpu_score(res.queue[i], sim, now))
        return res.queue.pop(idx)

    def choose_device_for_classical(self, job: JobSpec, stage: Stage, sim):
        if job.classical_devices and stage in job.classical_devices:
            return job.classical_devices[stage]
        if stage == "PRE" and job.t_pre_gpu_s is not None:
            return self._choose_cpu_vs_gpu(sim)
        if stage == "MID" and job.t_mid_gpu_s is not None:
            return self._choose_cpu_vs_gpu(sim)
        if stage == "TRANSFORM" and job.t_transform_gpu_s is not None:
            return self._choose_cpu_vs_gpu(sim)
        if stage == "POST" and job.t_post_gpu_s is not None:
            return self._choose_cpu_vs_gpu(sim)
        return "CPU"

    def _choose_cpu_vs_gpu(self, sim):
        Wcpu = sim.node_workload("CPU")
        Wgpu = sim.node_workload("GPU")
        return "GPU" if Wcpu > Wgpu else "CPU"

    def _cpu_gpu_score(self, task, sim, now: float) -> float:
        age = max(0.0, now - task.enqueued_at)
        aging = self.cfg.aging_weight * age
        size_penalty = self.cfg.size_weight * task.duration_s

        qa_backlog = sim.queue_plus_running("QA")
        dqc_backlog = sim.queue_plus_running("DQC")

        next_node = sim.stage_next_node(task)
        feeds_qa = next_node in ("QA", "QA_CTRL")
        feeds_dqc = next_node in ("DQC", "DQC_CTRL")

        feed_bonus = 0.0
        if feeds_qa and qa_backlog < self.cfg.qa_min_backlog:
            feed_bonus += self.cfg.feed_qa_bonus
        if feeds_dqc and dqc_backlog < self.cfg.dqc_min_backlog:
            feed_bonus += self.cfg.feed_dqc_bonus

        if next_node is not None:
            pressure = sim.node_workload(task.device) - sim.node_workload(next_node)
        else:
            pressure = 0.0

        return feed_bonus + pressure + aging - size_penalty

    def _ewma_lambda(self, t: float, last_t: Optional[float], lam: float) -> float:
        if last_t is None:
            return lam
        dt = max(1e-9, t - last_t)
        inst = 1.0 / dt
        a = self.cfg.ewma_alpha
        return (1.0 - a) * lam + a * inst

    def _argmin_batch_size(self, O: float, lam: float, W: float, b_max: int, q_len: int) -> int:
        upper = min(b_max, q_len)
        best_b = 1
        best_J = float("inf")
        for b in range(1, upper + 1):
            J = (O / b) + W * ((b - 1) / (2.0 * lam))
            if J < best_J:
                best_J = J
                best_b = b
        return best_b

    def _maybe_batch_qa(self, sim, qa_res) -> None:
        if any(t.stage == "QA_BATCH" for t in qa_res.queue):
            return
        qa_tasks = [t for t in qa_res.queue if t.stage == "QA_CTRL_PROGRAM"]
        if len(qa_tasks) <= 1:
            return
        if sim._oldest_wait_for_resource(qa_res) >= self.cfg.qa_hard_timeout_s:
            qa_tasks.sort(key=lambda t: t.enqueued_at)
            sim.commit_qa_batch(qa_tasks[: self.cfg.qa_max_batch_tasks])
            return

        lam = max(self.cfg.lambda_floor, self._qa_lambda)
        O = sim.qa_model.program_us * 1e-6

        dqc_work = sim.node_workload("DQC")
        cpu_work = sim.node_workload("CPU")
        pressure_factor = 0.8 if dqc_work > cpu_work else 1.0
        W = self.cfg.W_QA * pressure_factor

        qa_tasks.sort(key=lambda t: t.enqueued_at)
        b_star = self._argmin_batch_size(O, lam, W, self.cfg.qa_max_batch_tasks, len(qa_tasks))
        if b_star > 1:
            sim.commit_qa_batch(qa_tasks[:b_star])

    def _maybe_batch_dqc(self, sim, dqc_res) -> None:
        if any(t.stage == "DQC_BATCH" for t in dqc_res.queue):
            return
        dqc_tasks = [t for t in dqc_res.queue if t.stage == "DQC_CTRL_STAGE"]
        if len(dqc_tasks) <= 1:
            return
        if sim._oldest_wait_for_resource(dqc_res) >= self.cfg.dqc_hard_timeout_s:
            dqc_tasks.sort(key=lambda t: t.enqueued_at)
            chosen = sim.cap_dqc_tasks(dqc_tasks, self.cfg)
            if len(chosen) > 1:
                sim.commit_dqc_batch(chosen)
            return

        lam = max(self.cfg.lambda_floor, self._dqc_lambda)
        O = sim.dqc_model.subjob_overhead_s

        dqc_work = sim.node_workload("DQC")
        cpu_work = sim.node_workload("CPU")
        W = self.cfg.W_DQC * (1.2 if dqc_work < 0.5 * cpu_work else 0.9)

        dqc_tasks.sort(key=lambda t: t.enqueued_at)
        b_star = self._argmin_batch_size(O, lam, W, self.cfg.dqc_max_batch_tasks, len(dqc_tasks))
        if b_star <= 1:
            return

        chosen = sim.cap_dqc_tasks(dqc_tasks[:b_star], self.cfg)
        if len(chosen) > 1:
            sim.commit_dqc_batch(chosen)


@dataclass
class ABOConfig:
    ewma_alpha: float = 0.2
    lambda_floor: float = 1e-3
    W_QA: float = 1.0
    W_DQC: float = 1.0

    qa_max_batch_tasks: int = 16
    dqc_max_batch_tasks: int = 32
    dqc_max_total_exec: int = 2_000_000
    dqc_max_batch_pred_time_s: Optional[float] = 6.0

    qa_hard_timeout_s: float = 0.020
    dqc_hard_timeout_s: float = 0.200


class ABO(PolicyBase):
    """Adaptive Batch-Optimal policy (arrival-rate aware batching)."""

    name = "abo"

    def __init__(self, cfg: ABOConfig):
        self.cfg = cfg
        self._qa_last_arrival_t: Optional[float] = None
        self._dqc_last_arrival_t: Optional[float] = None
        self._qa_lambda: float = 0.0
        self._dqc_lambda: float = 0.0

    def on_enqueue(self, task, sim) -> None:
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

    def maybe_form_batches(self, sim) -> None:
        for res in sim.group_resources("QA_CTRL"):
            self._form_qa(sim, res)
        for res in sim.group_resources("DQC_CTRL"):
            self._form_dqc(sim, res)

    def _form_qa(self, sim, qa_res) -> None:
        if any(t.stage == "QA_BATCH" for t in qa_res.queue):
            return
        qa_tasks = [t for t in qa_res.queue if t.stage == "QA_CTRL_PROGRAM"]
        if len(qa_tasks) <= 1:
            return
        if sim._oldest_wait_for_resource(qa_res) >= self.cfg.qa_hard_timeout_s:
            qa_tasks.sort(key=lambda t: t.enqueued_at)
            sim.commit_qa_batch(qa_tasks[: self.cfg.qa_max_batch_tasks])
            return

        lam = max(self.cfg.lambda_floor, self._qa_lambda)
        O = sim.qa_model.program_us * 1e-6
        W = self.cfg.W_QA
        b_star = self._argmin_batch_size(O, lam, W, self.cfg.qa_max_batch_tasks, len(qa_tasks))

        qa_tasks.sort(key=lambda t: t.enqueued_at)
        sim.commit_qa_batch(qa_tasks[:b_star])

    def _form_dqc(self, sim, dqc_res) -> None:
        if any(t.stage == "DQC_BATCH" for t in dqc_res.queue):
            return
        dqc_tasks = [t for t in dqc_res.queue if t.stage == "DQC_CTRL_STAGE"]
        if len(dqc_tasks) <= 1:
            return
        if sim._oldest_wait_for_resource(dqc_res) >= self.cfg.dqc_hard_timeout_s:
            dqc_tasks.sort(key=lambda t: t.enqueued_at)
            chosen = sim.cap_dqc_tasks(dqc_tasks, self.cfg)
            if len(chosen) > 1:
                sim.commit_dqc_batch(chosen)
            return

        lam = max(self.cfg.lambda_floor, self._dqc_lambda)
        O = sim.dqc_model.subjob_overhead_s
        W = self.cfg.W_DQC
        b_star = self._argmin_batch_size(O, lam, W, self.cfg.dqc_max_batch_tasks, len(dqc_tasks))

        dqc_tasks.sort(key=lambda t: t.enqueued_at)
        chosen = sim.cap_dqc_tasks(dqc_tasks[:b_star], self.cfg)
        if len(chosen) > 1:
            sim.commit_dqc_batch(chosen)

    def _update_lambda(self, t: float, last_t: Optional[float], lam: float) -> float:
        if last_t is None:
            return lam
        dt = max(1e-9, t - last_t)
        inst = 1.0 / dt
        a = self.cfg.ewma_alpha
        return (1.0 - a) * lam + a * inst

    def _argmin_batch_size(self, O: float, lam: float, W: float, b_max: int, q_len: int) -> int:
        upper = min(b_max, q_len)
        best_b = 1
        best_J = float("inf")
        for b in range(1, upper + 1):
            J = (O / b) + W * ((b - 1) / (2.0 * lam))
            if J < best_J:
                best_J = J
                best_b = b
        return best_b


@dataclass
class HOBAConfig:
    qa_min_backlog: int = 2
    dqc_min_backlog: int = 2

    qa_lambda: float = 1.0
    dqc_mu: float = 1.0

    qa_max_batch_tasks: int = 16
    dqc_max_batch_tasks: int = 32
    dqc_max_total_exec: int = 2_000_000
    dqc_max_batch_pred_time_s: Optional[float] = 6.0
    dqc_max_batch_locked_s: Optional[float] = None

    decision_quantum_s: float = 0.002

    qa_hard_timeout_s: float = 0.020
    dqc_hard_timeout_s: float = 0.200

    w_feed_qa: float = 3.0
    w_feed_dqc: float = 3.0
    w_other: float = 1.0


class HOBA(PolicyBase):
    """Overhead-balanced adaptive policy (queue-aware dispatch + batching)."""

    name = "hoba"

    def __init__(self, cfg: HOBAConfig):
        self.cfg = cfg

    def pick_next_task(self, res, now: float, sim):
        if not res.queue:
            return None

        if res.name.startswith("QA") or res.name.startswith("DQC"):
            for i, t in enumerate(res.queue):
                if t.stage in ("QA_BATCH", "DQC_BATCH"):
                    return res.queue.pop(i)
            k = 0.05
            idx = min(
                range(len(res.queue)),
                key=lambda i: (res.queue[i].duration_s - k * (now - res.queue[i].enqueued_at)),
            )
            return res.queue.pop(idx)

        qa_backlog = sim.queue_plus_running("QA")
        dqc_backlog = sim.queue_plus_running("DQC")

        def weight(task) -> float:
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

        idx = max(range(len(res.queue)), key=lambda i: (weight(res.queue[i]), -res.queue[i].enqueued_at))
        return res.queue.pop(idx)

    def maybe_form_batches(self, sim) -> None:
        for res in sim.group_resources("QA_CTRL"):
            self._form_qa(sim, res)
        for res in sim.group_resources("DQC_CTRL"):
            self._form_dqc(sim, res)

    def _form_qa(self, sim, qa_res) -> None:
        if any(t.stage == "QA_BATCH" for t in qa_res.queue):
            return
        qa_tasks = [t for t in qa_res.queue if t.stage == "QA_CTRL_PROGRAM"]
        if len(qa_tasks) <= 1:
            return
        if sim._oldest_wait_for_resource(qa_res) >= self.cfg.qa_hard_timeout_s:
            qa_tasks.sort(key=lambda t: t.enqueued_at)
            sim.commit_qa_batch(qa_tasks[: self.cfg.qa_max_batch_tasks])
            return
        qa_tasks.sort(key=lambda t: t.enqueued_at)
        sim.commit_qa_batch(qa_tasks[: self.cfg.qa_max_batch_tasks])

    def _form_dqc(self, sim, dqc_res) -> None:
        if any(t.stage == "DQC_BATCH" for t in dqc_res.queue):
            return
        dqc_tasks = [t for t in dqc_res.queue if t.stage == "DQC_CTRL_STAGE"]
        if len(dqc_tasks) <= 1:
            return
        if sim._oldest_wait_for_resource(dqc_res) >= self.cfg.dqc_hard_timeout_s:
            dqc_tasks.sort(key=lambda t: t.enqueued_at)
            chosen = sim.cap_dqc_tasks(dqc_tasks, self.cfg)
            if len(chosen) > 1:
                sim.commit_dqc_batch(chosen)
            return
        dqc_tasks.sort(key=lambda t: t.enqueued_at)
        chosen = sim.cap_dqc_tasks(dqc_tasks[: self.cfg.dqc_max_batch_tasks], self.cfg)
        if len(chosen) > 1:
            sim.commit_dqc_batch(chosen)


__all__ = [
    "PolicyBase",
    "TimeoutBatchCfg",
    "TimeoutBatchPolicy",
    "GMPCfg",
    "GMPPolicy",
    "ABOConfig",
    "ABO",
    "HOBAConfig",
    "HOBA",
]
