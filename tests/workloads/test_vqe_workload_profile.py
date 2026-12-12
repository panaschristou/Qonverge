from __future__ import annotations

from hybridqc.workloads.profiles import make_workload_jobs


def test_vqe_jobs_have_sampled_update_budgets_and_convergence_metadata() -> None:
    jobs = make_workload_jobs("vqe", 8, seed=11)
    assert jobs
    saw_early_convergence = False
    for job in jobs:
        max_updates = int(job.meta["vqe_max_param_updates"])
        actual_updates = int(job.meta["vqe_param_updates"])
        assert 20 < max_updates < 100
        assert 1 <= actual_updates <= max_updates
        assert int(job.meta["vqe_gradient_evals_per_update"]) == int(job.dqc_num_circuits)
        assert job.classical_devices is not None
        assert job.classical_devices.get("MID") == "GPU"
        assert job.classical_devices.get("PRE") == "CPU"
        assert "SEND_QA" in tuple(job.pipeline or ())
        assert "DQC" in tuple(job.pipeline or ())
        if bool(job.meta["vqe_converged"]):
            assert actual_updates < max_updates
            saw_early_convergence = True
    assert saw_early_convergence
