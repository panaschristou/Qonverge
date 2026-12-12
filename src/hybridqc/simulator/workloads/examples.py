"""Example workloads for the HCU simulator."""

from __future__ import annotations

from typing import Any, Dict, List

import random

from hybridqc.simulator.policies.legacy import PolicyBase
from hybridqc.simulator.engine.step_sim import HCUSim, SimKnobs
from hybridqc.simulator.workloads.spec import JobSpec
from hybridqc.simulator.workloads.profiles import (
    list_profiled_workloads,
    list_repo_workloads,
    make_mixed_workload_jobs,
    make_workload_jobs,
    workload_stage_map,
)


def make_sweep_jobs(n_jobs: int, base_id: int = 0, seed: int = 0) -> List[JobSpec]:
    jobs: List[JobSpec] = []
    rng = random.Random(seed)
    for i in range(n_jobs):
        if rng.random() < 0.7:
            qa_shots = rng.choice([200, 300, 400, 600])
            dqc_num_circuits = rng.choice([16, 24, 32])
            dqc_shots = rng.choice([150, 200, 300])
            circuit_len = rng.choice([50.0, 70.0, 90.0])
            dqc_qubits = rng.choice([20, 24, 28, 32])
        else:
            qa_shots = rng.choice([800, 1000, 1200])
            dqc_num_circuits = rng.choice([32, 48, 64])
            dqc_shots = rng.choice([300, 450, 600])
            circuit_len = rng.choice([100.0, 130.0, 160.0])
            dqc_qubits = rng.choice([36, 40, 44, 48])

        jobs.append(
            JobSpec(
                job_id=base_id + i,
                workload="portfolio_sweep",
                qa_shots=qa_shots,
                dqc_num_circuits=dqc_num_circuits,
                dqc_shots=dqc_shots,
                dqc_circuit_len_us=circuit_len,
                dqc_logical_qubits=dqc_qubits,
                t_pre_cpu_s=0.030,
                t_mid_cpu_s=0.020,
                t_transform_cpu_s=0.006,
                t_post_cpu_s=0.012,
                qa_in_bytes=8_192,
                qa_out_bytes=16_384,
                dqc_in_bytes=64_000,
                dqc_out_bytes=16_384,
            )
        )
    return jobs


def run_one(policy: PolicyBase, jobs: List[JobSpec], seed: int = 0) -> Dict[str, Any]:
    sim = HCUSim(
        knobs=SimKnobs(cpu_num_devices=4, gpu_num_devices=4),
        policy=policy,
        seed=seed,
    )
    sim.submit_jobs(jobs)
    sim.run()
    return sim.report()


__all__ = [
    "list_profiled_workloads",
    "list_repo_workloads",
    "make_mixed_workload_jobs",
    "make_sweep_jobs",
    "make_workload_jobs",
    "run_one",
    "workload_stage_map",
]
