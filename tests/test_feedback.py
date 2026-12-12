from hybridqc.simulator.workloads.spec import JobSpec
from hybridqc.subroutines.qec import (
    QECConfig, ensure_qec_state, handle_after_apply, handle_after_dqc, qec_next_stage,
)


def test_feedback_chain_and_drain():
    cfg = QECConfig(enabled=True, rounds=3, mode="pipelined", backlog_limit=1)
    job = JobSpec(job_id=8)
    ensure_qec_state(job, 6e-6, cfg)
    assert job.meta["qec_total_rounds"] == 3
    chain = ["QEC_READOUT", "QEC_SYNDROME_TX", "QEC_DECODE", "QEC_FEEDBACK_TX", "QEC_CTRL_APPLY"]
    assert [qec_next_stage(stage) for stage in chain] == chain[1:] + [None]
    assert handle_after_dqc(job, cfg) == ["QEC_READOUT", "DQC"]
    assert handle_after_dqc(job, cfg) == ["QEC_READOUT"]
    assert job.meta["qec_wait_round"]
    assert handle_after_apply(job, cfg) == (["DQC"], False)
    assert handle_after_dqc(job, cfg) == ["QEC_READOUT"]
    assert handle_after_apply(job, cfg) == ([], False)
    assert handle_after_apply(job, cfg) == ([], True)
    assert handle_after_apply(job, cfg) == ([], False)
    assert job.meta["qec_pending"] == 0
