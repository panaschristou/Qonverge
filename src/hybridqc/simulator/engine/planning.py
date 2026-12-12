"""Offline planning helpers for static HCU campaigns."""

from __future__ import annotations

from dataclasses import dataclass
from typing import List, Optional

from hybridqc.hcu.runtime_profiles import IBMDQCModel
from hybridqc.simulator.workloads.spec import JobSpec


@dataclass
class DQCPlanCaps:
    max_tasks: int = 32
    max_total_exec: int = 2_000_000
    max_batch_pred_time_s: Optional[float] = 6.0


def _job_exec(j: JobSpec) -> int:
    return j.dqc_num_circuits * j.dqc_shots


def _job_exec_time_s(dqc: IBMDQCModel, j: JobSpec) -> float:
    circuit_len_us = j.dqc_circuit_len_us
    if j.dqc_depth is not None:
        circuit_len_us = dqc.circuit_len_us_from_depth(j.dqc_depth)
    elif j.gate_count_1q is not None and j.gate_count_2q is not None:
        circuit_len_us = dqc.circuit_len_us_from_gates(j.gate_count_1q, j.gate_count_2q)
    per_circuit_us, per_shot_us = dqc.overheads_us(j)
    per_exec_s = (dqc.rep_delay_us + circuit_len_us + per_shot_us) * 1e-6
    return _job_exec(j) * per_exec_s + j.dqc_num_circuits * (per_circuit_us * 1e-6)


def plan_dqc_batches_ffd(
    jobs: List[JobSpec], dqc: IBMDQCModel, caps: DQCPlanCaps
) -> List[List[int]]:
    """
    First-fit decreasing bin packing on DQC execution time.

    Returns:
        List of batches, each a list of job_ids.
    """
    ordered = sorted(
        jobs,
        key=lambda j: (_job_exec_time_s(dqc, j), _job_exec(j)),
        reverse=True,
    )

    batches: List[List[int]] = []
    batch_exec: List[int] = []
    batch_exec_time: List[float] = []

    for j in ordered:
        j_exec = _job_exec(j)
        j_exec_time = _job_exec_time_s(dqc, j)
        placed = False

        for idx in range(len(batches)):
            if len(batches[idx]) + 1 > caps.max_tasks:
                continue
            if batch_exec[idx] + j_exec > caps.max_total_exec:
                continue
            if caps.max_batch_pred_time_s is not None:
                pred = dqc.subjob_overhead_s + batch_exec_time[idx] + j_exec_time
                if pred > caps.max_batch_pred_time_s:
                    continue

            batches[idx].append(j.job_id)
            batch_exec[idx] += j_exec
            batch_exec_time[idx] += j_exec_time
            placed = True
            break

        if not placed:
            batches.append([j.job_id])
            batch_exec.append(j_exec)
            batch_exec_time.append(j_exec_time)

    return batches


def order_dqc_batches(
    jobs_by_id: dict[int, JobSpec],
    dqc: IBMDQCModel,
    batches: List[List[int]],
    rule: str = "spt",
) -> List[List[int]]:
    """
    Order DQC batches by predicted batch time.

    rule:
      - "spt": shortest predicted batch time first
      - "lpt": longest predicted batch time first
      - "fifo": keep planner order
    """
    if rule == "fifo":
        return batches

    def batch_pred_time(batch: List[int]) -> float:
        total = dqc.subjob_overhead_s
        for jid in batch:
            j = jobs_by_id[jid]
            total += _job_exec_time_s(dqc, j)
        return total

    scored = [(batch_pred_time(b), b) for b in batches]
    scored.sort(key=lambda x: x[0], reverse=(rule == "lpt"))
    return [b for _, b in scored]


__all__ = ["DQCPlanCaps", "order_dqc_batches", "plan_dqc_batches_ffd"]
