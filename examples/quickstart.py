"""Illustrative hardware timings for a small shared QEC workload."""

from dataclasses import replace

import hybridqc
import hybridqc.hcu
from hybridqc.hcu.links import NVQLinkModel
from hybridqc.native import simulate_once
from hybridqc.subroutines.qec import qec_code_stats
from hybridqc.validation.qec_validation import JobSpec, qec_workload_ladder_config, prepare_qec_case


def simulate(*, jobs=4, slots=1, bandwidth=1.0, buffer_slots=2):
    """Compare the same circuit on a node with shared decoder and link capacity."""
    if min(jobs, slots) < 1 or bandwidth <= 0 or buffer_slots < 2:
        raise ValueError("Use positive counts and bandwidth, and at least two buffer slots.")
    graph = hybridqc.hcu.make_default_hcu_graph(
        cpu_num_devices=8, gpu_num_devices=slots, dqc_ctrl_num_devices=8,
        nvq=NVQLinkModel(rtt_latency_us=0.1, bandwidth_GBps=bandwidth),
    )
    graph.nodes["DQC"] = replace(graph.nodes["DQC"], num_devices=8)
    batch = [
        JobSpec(job_id=i, pipeline=("DQC",), dqc_num_circuits=1, dqc_shots=1,
                dqc_circuit_len_us=32.0, dqc_logical_qubits=4)
        for i in range(1, jobs + 1)
    ]
    cfg = qec_workload_ladder_config("explicit")
    cfg.rounds = 32
    cfg.decode_s = 4e-6
    cfg.syndrome_bytes = 4096
    # Align the reference point with this circuit so decode_s is per call.
    cfg.decode_reference_syndromes = qec_code_stats(batch[0], cfg).checks
    cfg.decode_reference_distance = cfg.code_distance
    # The native buffers include the round in service.
    cfg.backlog_limit = buffer_slots - 1
    config, work = prepare_qec_case(batch, cfg, graph=graph)
    result = simulate_once(config, work)
    if result.jobs_completed != jobs or result.stage_count["QEC_DECODE"] != jobs * cfg.rounds:
        raise RuntimeError("Incomplete QEC workload")
    return result


if __name__ == "__main__":
    summary = simulate()
    print(f"{summary.jobs_completed} jobs, {summary.stage_count['QEC_DECODE']} decodes")
    print(f"Simulated completion time {1e6 * summary.total_time_s:.3f} µs")
