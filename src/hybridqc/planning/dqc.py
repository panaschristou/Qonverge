"""Pure planning contracts and algorithms for static DQC campaigns."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass

from hybridqc.hcu.runtime_profiles import IBMDQCModel
from hybridqc.workloads.spec import JobSpec


@dataclass
class DQCPlanCaps:
    max_tasks: int = 32
    max_total_exec: int = 2_000_000
    max_batch_pred_time_s: float | None = 6.0


@dataclass(frozen=True)
class DQCJobPlanFacts:
    num_circuits: int
    shots: int
    circuit_len_us: float
    per_circuit_overhead_us: float
    per_shot_overhead_us: float
    execution_count: int
    predicted_work_s: float


PlanDQCBatches = Callable[
    [list[JobSpec], IBMDQCModel, DQCPlanCaps],
    list[list[int]],
]
OrderDQCBatches = Callable[
    [dict[int, JobSpec], IBMDQCModel, list[list[int]], str],
    list[list[int]],
]


@dataclass(frozen=True)
class DQCPlanningStrategy:
    """Injectable DQC batch construction and ordering behavior."""

    plan_batches: PlanDQCBatches
    order_batches: OrderDQCBatches


def dqc_job_plan_facts(dqc: IBMDQCModel, job: JobSpec) -> DQCJobPlanFacts:
    num_circuits = int(job.dqc_num_circuits)
    shots = int(job.dqc_shots)
    circuit_len_us = float(job.dqc_circuit_len_us)
    if job.dqc_depth is not None:
        circuit_len_us = float(dqc.circuit_len_us_from_depth(job.dqc_depth))
    elif job.gate_count_1q is not None and job.gate_count_2q is not None:
        circuit_len_us = float(dqc.circuit_len_us_from_gates(job.gate_count_1q, job.gate_count_2q))
    per_circuit_us, per_shot_us = dqc.overheads_us(job)
    execution_count = num_circuits * shots
    per_exec_s = (dqc.rep_delay_us + circuit_len_us + per_shot_us) * 1e-6
    predicted_work_s = execution_count * per_exec_s + num_circuits * (per_circuit_us * 1e-6)
    return DQCJobPlanFacts(
        num_circuits=num_circuits,
        shots=shots,
        circuit_len_us=circuit_len_us,
        per_circuit_overhead_us=float(per_circuit_us),
        per_shot_overhead_us=float(per_shot_us),
        execution_count=execution_count,
        predicted_work_s=float(predicted_work_s),
    )


def _job_exec(job: JobSpec) -> int:
    return job.dqc_num_circuits * job.dqc_shots


def _job_exec_time_s(dqc: IBMDQCModel, job: JobSpec) -> float:
    return dqc_job_plan_facts(dqc, job).predicted_work_s


def _require_unique_job_ids(jobs: list[JobSpec]) -> None:
    job_ids = [int(job.job_id) for job in jobs]
    if len(job_ids) != len(set(job_ids)):
        raise ValueError("duplicate planning job id")


def plan_dqc_batches_ffd(
    jobs: list[JobSpec],
    dqc: IBMDQCModel,
    caps: DQCPlanCaps,
) -> list[list[int]]:
    """Pack DQC jobs with deterministic first-fit decreasing execution time."""

    _require_unique_job_ids(jobs)
    ordered = sorted(
        jobs,
        key=lambda job: (
            -_job_exec_time_s(dqc, job),
            -_job_exec(job),
            int(job.job_id),
        ),
    )

    batches: list[list[int]] = []
    batch_exec: list[int] = []
    batch_exec_time: list[float] = []

    for job in ordered:
        job_exec = _job_exec(job)
        job_exec_time = _job_exec_time_s(dqc, job)
        placed = False

        for index, batch in enumerate(batches):
            if len(batch) + 1 > caps.max_tasks:
                continue
            if batch_exec[index] + job_exec > caps.max_total_exec:
                continue
            if caps.max_batch_pred_time_s is not None:
                predicted = dqc.subjob_overhead_s + batch_exec_time[index] + job_exec_time
                if predicted > caps.max_batch_pred_time_s:
                    continue

            batch.append(job.job_id)
            batch_exec[index] += job_exec
            batch_exec_time[index] += job_exec_time
            placed = True
            break

        if not placed:
            batches.append([job.job_id])
            batch_exec.append(job_exec)
            batch_exec_time.append(job_exec_time)

    return batches


def order_dqc_batches(
    jobs_by_id: dict[int, JobSpec],
    dqc: IBMDQCModel,
    batches: list[list[int]],
    rule: str = "spt",
) -> list[list[int]]:
    """Order DQC batches by predicted duration using SPT, LPT, or FIFO."""

    normalized_rule = str(rule).strip().lower()
    if normalized_rule not in {"spt", "lpt", "fifo"}:
        raise ValueError("planning rule must be spt, lpt, or fifo")
    if normalized_rule == "fifo":
        return batches

    def batch_pred_time(batch: list[int]) -> float:
        total = dqc.subjob_overhead_s
        for job_id in batch:
            total += _job_exec_time_s(dqc, jobs_by_id[job_id])
        return total

    scored = [(batch_pred_time(batch), batch) for batch in batches]
    scored.sort(
        key=lambda item: (
            -item[0] if normalized_rule == "lpt" else item[0],
            tuple(int(job_id) for job_id in item[1]),
        )
    )
    return [batch for _, batch in scored]


DEFAULT_DQC_PLANNING_STRATEGY = DQCPlanningStrategy(
    plan_batches=plan_dqc_batches_ffd,
    order_batches=order_dqc_batches,
)


__all__ = [
    "DEFAULT_DQC_PLANNING_STRATEGY",
    "DQCJobPlanFacts",
    "DQCPlanCaps",
    "DQCPlanningStrategy",
    "dqc_job_plan_facts",
    "order_dqc_batches",
    "plan_dqc_batches_ffd",
]
