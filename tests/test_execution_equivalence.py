from dataclasses import replace

import pytest

from hybridqc.hcu.links import NVQLinkModel
from hybridqc.native import simulate_once
from hybridqc.subroutines.qec import qec_code_stats
from hybridqc.validation import qec_validation as qec


def test_finite_buffer_with_a_blocked_fifo_transfer():
    """A stalled plan must never be reported as a completed job."""
    graph = qec.make_default_hcu_graph(
        cpu_num_devices=1, gpu_num_devices=1, dqc_ctrl_num_devices=1,
        nvq=NVQLinkModel(rtt_latency_us=0.1, bandwidth_GBps=8),
    )
    job = qec.JobSpec(job_id=1, pipeline=("DQC",), dqc_num_circuits=1, dqc_shots=1,
                      dqc_circuit_len_us=32.0, dqc_logical_qubits=4)
    cfg = qec.qec_workload_ladder_config("explicit")
    cfg.rounds = 16
    cfg.backlog_limit = 1
    cfg.decode_s = 4e-6
    cfg.syndrome_bytes = 4096
    cfg.decode_reference_syndromes = qec_code_stats(job, cfg).checks
    cfg.decode_reference_distance = cfg.code_distance
    results = []
    for as_json in (False, True):
        config, jobs = qec.prepare_qec_case([job], cfg, execution="explicit", graph=graph)
        assert config.policy.name == "operation_fifo_v1"
        strict = replace(config, policy=replace(config.policy, name="fifo"))
        with pytest.raises(ValueError, match="scheduler quiesced"):
            simulate_once(strict, jobs)
        pressure = replace(config, policy=replace(config.policy, name="max_pressure"))
        assert simulate_once(pressure, jobs).stage_count["QEC_CTRL_APPLY"] == cfg.rounds
        result = simulate_once(config, jobs, prefer_json_fast_path=as_json)
        assert result.stage_count["QEC_CTRL_APPLY"] == cfg.rounds
        results.append(result)
    qec.assert_qec_runtime_summary_matches(*results, jobs_completed=1)


def test_mixed_jobs_have_the_same_observable_results():
    """Both input formats must preserve every decode across four concurrent jobs."""
    jobs = qec.qec_workload_ladder_jobs("mixed", 1, workload_scale=0.001)
    cfg = qec.qec_workload_ladder_config("explicit")
    cfg.rounds = 5
    direct = qec.run_qec_case(jobs, cfg, execution="explicit")
    config, inputs = qec.prepare_qec_case(jobs, cfg, execution="explicit")
    decoded = simulate_once(config, inputs, prefer_json_fast_path=True)
    qec.assert_qec_runtime_summary_matches(decoded, direct, jobs_completed=4)
    assert direct.stage_count["QEC_DECODE"] == 135
    assert direct.qec_final_apply_s
