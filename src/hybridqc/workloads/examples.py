"""Engine-independent example workload constructors."""

from __future__ import annotations

import random

from hybridqc.workloads.spec import JobSpec


def make_sweep_jobs(n_jobs: int, base_id: int = 0, seed: int = 0) -> list[JobSpec]:
    jobs: list[JobSpec] = []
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


__all__ = ["make_sweep_jobs"]
