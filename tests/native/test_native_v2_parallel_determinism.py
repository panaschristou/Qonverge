from __future__ import annotations

from copy import deepcopy

import pytest

from hybridqc.native import bindings
from hybridqc.validation import qec_validation as qec

THREAD_ENV = "HYBRIDQC_V2_PARALLEL_THREADS"


def _fixture_input() -> tuple[dict, list[dict]]:
    graph = qec.make_default_hcu_graph(cpu_num_devices=2, gpu_num_devices=2, dqc_ctrl_num_devices=2)
    jobs = [
        qec.JobSpec(
            job_id=i, pipeline=("PRE", "DQC"), dqc_num_circuits=1, dqc_shots=1,
            dqc_circuit_len_us=8.0, dqc_logical_qubits=4,
        )
        for i in range(1, 4)
    ]
    cfg = qec.qec_workload_ladder_config("explicit")
    cfg.rounds = 4
    config, prepared = qec.prepare_qec_case(jobs, cfg, graph=graph, execution="explicit")
    return config.to_dict(), [job.to_dict() for job in prepared]


def _disjoint_fixture_input() -> tuple[dict, list[dict]]:
    config, jobs = _fixture_input()
    devices = ("CPU", "GPU", "DQC_CTRL")
    for job, device in zip(jobs, devices, strict=True):
        job["arrive_time_s"] = 0.0
        job["tasks"] = [job["tasks"][0]]
        job["tasks"][0]["device"] = device
    return config, jobs


def _run_native(config: dict, jobs: list[dict]) -> dict:
    native = bindings._native_mod
    if native is None or not hasattr(native, "simulate_once_obj"):
        pytest.skip("native extension unavailable")
    return dict(native.simulate_once_obj(deepcopy(config), deepcopy(jobs)))


def _without_parallel_note(summary: dict) -> dict:
    normalized = deepcopy(summary)
    normalized["notes"] = [
        note for note in normalized.get("notes", []) if note != "deterministic_parallel_domains"
    ]
    return normalized


def test_parallel_domains_are_bitwise_deterministic(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    config, jobs = _disjoint_fixture_input()
    config["runtime"]["scheduler"]["parallel_domains"] = True
    results = []
    for threads in (1, 2, 4, 8):
        monkeypatch.setenv(THREAD_ENV, str(threads))
        result = _run_native(config, jobs)
        assert result == _run_native(config, jobs)
        results.append(result)

    assert all(result == results[0] for result in results[1:])
    assert "deterministic_parallel_domains" in results[0]["notes"]


def test_parallel_domains_preserve_serial_semantics(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    config, jobs = _fixture_input()
    config["runtime"]["scheduler"]["parallel_domains"] = False
    serial = _run_native(config, jobs)

    config["runtime"]["scheduler"]["parallel_domains"] = True
    monkeypatch.setenv(THREAD_ENV, "4")
    parallel = _run_native(config, jobs)

    assert _without_parallel_note(parallel) == serial
