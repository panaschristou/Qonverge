"""QEC runtime scheduling primitives used by the HCU engine."""

from __future__ import annotations

from hybridqc.subroutines.qec import (
    QECConfig,
    QEC_DRAIN_STAGES,
    QEC_STAGES,
    ensure_qec_state,
    handle_after_apply,
    handle_after_dqc,
    qec_decode_time_s,
    qec_feedback_bytes,
    qec_next_stage,
    qec_syndrome_bytes,
    qec_uses_dynamic_fluid,
    qec_uses_fluid,
    qec_uses_full_stage,
    validate_qec_config,
)

QEC_FLUID_LINK_COMPETE_STAGES = {
    "SEND_DQC",
    "RECV_DQC",
    "COMPILATION_IR_TX",
    "CUT_METADATA_TX",
    "CUT_RESULT_TX",
    "QEM_CALIB_TX",
}

__all__ = [
    "QECConfig",
    "QEC_DRAIN_STAGES",
    "QEC_FLUID_LINK_COMPETE_STAGES",
    "QEC_STAGES",
    "ensure_qec_state",
    "handle_after_apply",
    "handle_after_dqc",
    "qec_decode_time_s",
    "qec_feedback_bytes",
    "qec_next_stage",
    "qec_syndrome_bytes",
    "qec_uses_dynamic_fluid",
    "qec_uses_fluid",
    "qec_uses_full_stage",
    "validate_qec_config",
]
