"""Max-pressure HCU scheduling policy."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Optional

from .batching import (
    ABO,
    ABOConfig,
    GMPCfg,
    GMPPolicy,
    TimeoutBatchCfg,
    TimeoutBatchPolicy,
)
from hybridqc.subroutines.qec import QEC_DRAIN_STAGES
from hybridqc.simulator.workloads.spec import JobSpec, Stage
from .base import PolicyBase


@dataclass
class MaxPressureCfg:
    batching: str = "timeout"  # "timeout", "gmp", "abo", or "none"
    timeout_cfg: Optional[TimeoutBatchCfg] = None
    gmp_cfg: Optional[GMPCfg] = None
    abo_cfg: Optional[ABOConfig] = None
    gate_dqc_ctrl: bool = False
    gate_min_tasks: int = 2
    gate_max_wait_s: float = 0.0
    stall_weight: float = 10.0
    name: str = "max_pressure"


class MaxPressurePolicy(PolicyBase):
    name = "max_pressure"

    def __init__(self, cfg: MaxPressureCfg = MaxPressureCfg()):
        self.cfg = cfg
        self.name = cfg.name or type(self).name
        self._batch_policy: Optional[PolicyBase] = None
        if cfg.batching == "timeout":
            self._batch_policy = TimeoutBatchPolicy(cfg.timeout_cfg or TimeoutBatchCfg())
        elif cfg.batching == "gmp":
            self._batch_policy = GMPPolicy(cfg.gmp_cfg or GMPCfg())
        elif cfg.batching == "abo":
            self._batch_policy = ABO(cfg.abo_cfg or ABOConfig())

    def on_enqueue(self, task, sim) -> None:
        if self._batch_policy is not None:
            self._batch_policy.on_enqueue(task, sim)

    def maybe_form_batches(self, sim) -> None:
        if self._batch_policy is not None:
            self._batch_policy.maybe_form_batches(sim)

    def choose_device_for_classical(self, job: JobSpec, stage: Stage, sim):
        if self._batch_policy is not None:
            return self._batch_policy.choose_device_for_classical(job, stage, sim)
        return super().choose_device_for_classical(job, stage, sim)

    def pick_next_task(self, res, now: float, sim):
        if not res.queue:
            return None

        eligible = list(res.queue)
        if self.cfg.gate_dqc_ctrl and sim._base_node_name(res.name) == "DQC_CTRL":
            dqc_tasks = [t for t in eligible if t.stage == "DQC_CTRL_STAGE"]
            if dqc_tasks:
                oldest_wait = sim._oldest_wait_for_resource(res)
                if len(dqc_tasks) < self.cfg.gate_min_tasks and oldest_wait < self.cfg.gate_max_wait_s:
                    eligible = [t for t in eligible if t.stage != "DQC_CTRL_STAGE"]

        if not eligible:
            return None

        def score(task) -> float:
            next_node = sim.stage_next_node(task)
            pressure = sim.node_workload(task.device)
            if next_node is not None:
                pressure -= sim.node_workload(next_node)
            age = max(0.0, now - task.enqueued_at)
            s = pressure + 0.01 * age
            if task.stage in QEC_DRAIN_STAGES and sim.qec_cfg.enabled and sim.qec_cfg.mode == "pipelined":
                pending = task.job.meta.get("qec_pending", 0) if task.job is not None else 0
                over = max(0, pending - sim.qec_cfg.backlog_limit)
                if over > 0:
                    s += self.cfg.stall_weight * over
            return s

        best = max(eligible, key=score)
        res.queue.remove(best)
        return best


__all__ = ["MaxPressureCfg", "MaxPressurePolicy"]
