"""Shared identifiers for the normalized native HCU schema."""

from __future__ import annotations

DEFAULT_SCHEMA_VERSION = 1

BASE_ID = {
    "QA_CTRL": 1,
    "DQC_CTRL": 2,
    "CPU": 3,
    "GPU": 4,
    "QA": 5,
    "DQC": 6,
    "QEC_DEDICATED": 7,
}

STAGE_ID = {
    "PRE": 1,
    "MID": 2,
    "TRANSFORM": 3,
    "POST": 4,
    "SEND_QA": 5,
    "QA_CTRL_PROGRAM": 6,
    "QA": 7,
    "QA_CTRL_READOUT": 8,
    "RECV_QA": 9,
    "SEND_DQC": 10,
    "DQC_CTRL_STAGE": 11,
    "DQC": 12,
    "DQC_CTRL_READOUT": 13,
    "RECV_DQC": 14,
    "QEC_READOUT": 15,
    "QEC_SYNDROME_TX": 16,
    "QEC_DECODE": 17,
    "QEC_FEEDBACK_TX": 18,
    "QEC_CTRL_APPLY": 19,
    "COMPILATION_ANALYZE": 20,
    "COMPILATION_ROUTE": 21,
    "COMPILATION_IR_TX": 22,
    "CUT_SELECT": 23,
    "CUT_METADATA_TX": 24,
    "CUT_PREPARE": 25,
    "CUT_RESULT_TX": 26,
    "CUT_RECONSTRUCT": 27,
    "QEM_CALIBRATE": 28,
    "QEM_CALIB_TX": 29,
    "QEM_APPLY": 30,
}


def base_node_name(name: str) -> str:
    if "_" in name:
        head, tail = name.rsplit("_", 1)
        if tail.isdigit():
            return head
    return name


__all__ = ["BASE_ID", "DEFAULT_SCHEMA_VERSION", "STAGE_ID", "base_node_name"]
