"""Device descriptors and provider nodes for HCU topologies."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Dict, Optional

from .runtime_profiles import (
    ClassicalRuntimeModel,
    ControlRuntimeModel,
    DQCSubroutineModel,
    DWaveQAModel,
    IBMDQCModel,
    StageRuntimeModel,
)

Node = str


@dataclass
class HCUNode:
    name: Node
    num_devices: int = 1
    memory_gb: float = 0.0
    qubits: int = 0
    notes: str = ""


@dataclass
class ControlModel:
    """Control-plane capacities for QA/DQC controllers."""

    qa_ctrl_capacity: int = 1
    dqc_ctrl_capacity: int = 1


@dataclass
class QAProviderNode:
    key: str
    label: str
    qubits: int
    qa_model: DWaveQAModel
    control_model: Optional[ControlModel] = None
    control_runtime: Optional[ControlRuntimeModel] = None
    notes: str = ""
    sources: Dict[str, str] = field(default_factory=dict)
    assumptions: Dict[str, Any] = field(default_factory=dict)
    node_name: Optional[str] = None

    def resolved_node_name(self) -> str:
        if self.node_name:
            return self.node_name
        return f"QA_{self.key.upper()}"

    def require_complete(self) -> None:
        missing = []
        if self.qubits is None:
            missing.append("qubits")
        if self.qa_model is None:
            missing.append("qa_model")
        if missing:
            raise ValueError(
                f"Provider '{self.key}' missing required fields: {', '.join(missing)}"
            )


@dataclass
class DQCProviderNode:
    key: str
    label: str
    qubits: int
    dqc_model: IBMDQCModel
    control_model: Optional[ControlModel] = None
    control_runtime: Optional[ControlRuntimeModel] = None
    notes: str = ""
    sources: Dict[str, str] = field(default_factory=dict)
    assumptions: Dict[str, Any] = field(default_factory=dict)
    node_name: Optional[str] = None

    def resolved_node_name(self) -> str:
        if self.node_name:
            return self.node_name
        return f"DQC_{self.key.upper()}"

    def require_complete(self) -> None:
        missing = []
        if self.qubits is None:
            missing.append("qubits")
        if self.dqc_model is None:
            missing.append("dqc_model")
        if missing:
            raise ValueError(
                f"Provider '{self.key}' missing required fields: {', '.join(missing)}"
            )


def ibm_default_node(*, qubits: int = 127) -> DQCProviderNode:
    return DQCProviderNode(
        key="ibm",
        label="IBM",
        qubits=qubits,
        dqc_model=IBMDQCModel.generic_ibm(),
        notes="Default IBM-like model.",
    )


def dwave_default_node(*, qubits: int = 0) -> QAProviderNode:
    model = DWaveQAModel.generic()
    return QAProviderNode(
        key="dwave",
        label="D-Wave",
        qubits=qubits or model.num_qubits,
        qa_model=model,
        notes="Default D-Wave-like model.",
    )


def ionq_aria_node() -> DQCProviderNode:
    return DQCProviderNode(
        key="ionq",
        label="IonQ Aria",
        qubits=21,
        dqc_model=IBMDQCModel(
            subjob_overhead_s=2.5,  # assumption
            rep_delay_us=300.0,  # assumption
            circuit_len_us=0.0,
            gate_time_ns=600_000.0,
            gate_time_1q_ns=135_000.0,
            gate_time_2q_ns=600_000.0,
            subroutines=DQCSubroutineModel(),  # no explicit subroutines modeled
        ),
        notes=(
            "Qubits and gate times from IonQ Aria performance specs. "
            "Overheads and rep_delay are assumptions."
        ),
        sources={
            "qubits": "https://www.ionq.com/resources/ionq-aria-practical-performance",
            "gate_time_1q_us": "https://www.ionq.com/resources/ionq-aria-practical-performance",
            "gate_time_2q_us": "https://www.ionq.com/resources/ionq-aria-practical-performance",
        },
        assumptions={
            "subjob_overhead_s": 2.5,
            "rep_delay_us": 300.0,
            "gate_time_ns_used_for_depth": 600_000.0,
            "depth_mapping": "Use 2Q gate time as depth-layer proxy",
            "subroutines": "No explicit shuttling/split/merge modeled for IonQ",
        },
    )


def quantinuum_h2_node() -> DQCProviderNode:
    return DQCProviderNode(
        key="quantinuum_h2",
        label="Quantinuum H2",
        qubits=56,
        dqc_model=IBMDQCModel(
            subjob_overhead_s=2.5,  # assumption
            rep_delay_us=300.0,  # assumption
            circuit_len_us=0.0,
            gate_time_ns=250_000.0,
            gate_time_1q_ns=100_000.0,
            gate_time_2q_ns=250_000.0,
            subroutines=DQCSubroutineModel(
                shuttle_us=50.0,
                split_us=200.0,
                merge_us=200.0,
                reorder_us=100.0,
                per_depth_shuttles=0.2,
                per_depth_reorders=0.1,
                per_circuit_splits=1.0,
                per_circuit_merges=1.0,
            ),
        ),
        notes=(
            "Qubits/connectivity from Quantinuum H2 data sheet. "
            "Gate/overhead timings are assumptions."
        ),
        sources={
            "qubits": "https://docs.quantinuum.com/h-series/data_sheets/Quantinuum%20H2%20Product%20Data%20Sheet.pdf",
            "connectivity": "https://docs.quantinuum.com/h-series/data_sheets/Quantinuum%20H2%20Product%20Data%20Sheet.pdf",
            "architecture": "https://docs.quantinuum.com/h-series/data_sheets/Quantinuum%20H2%20Product%20Data%20Sheet.pdf",
        },
        assumptions={
            "subjob_overhead_s": 2.5,
            "rep_delay_us": 300.0,
            "gate_time_1q_ns": 100_000.0,
            "gate_time_2q_ns": 250_000.0,
            "gate_time_ns_used_for_depth": 250_000.0,
            "depth_mapping": "Assumed trapped-ion layer time proxy",
            "subroutines": {
                "shuttle_us": 50.0,
                "split_us": 200.0,
                "merge_us": 200.0,
                "reorder_us": 100.0,
                "per_depth_shuttles": 0.2,
                "per_depth_reorders": 0.1,
                "per_circuit_splits": 1.0,
                "per_circuit_merges": 1.0,
            },
        },
    )


def quera_gemini_node() -> DQCProviderNode:
    return DQCProviderNode(
        key="quera",
        label="QuEra Gemini",
        qubits=260,
        dqc_model=IBMDQCModel(
            subjob_overhead_s=3.0,  # assumption
            rep_delay_us=0.0,
            circuit_len_us=0.0,
            gate_time_ns=400_000.0,
            gate_time_1q_ns=100_000.0,
            gate_time_2q_ns=400_000.0,
            subroutines=DQCSubroutineModel(
                reload_us=1_000_000.0,
                per_shot_reload=1.0,
            ),
        ),
        notes=(
            "Gemini gate-mode specs (qubits, repetition rate, gate-mode) "
            "from QuEra. Timing parameters are assumptions."
        ),
        sources={
            "qubits": "https://www.quera.com/gemini",
            "repetition_rate": "https://www.quera.com/gemini",
            "gate_mode": "https://www.quera.com/gemini",
            "connectivity": "https://www.quera.com/gemini",
        },
        assumptions={
            "subjob_overhead_s": 3.0,
            "rep_delay_us": 0.0,
            "rep_delay_mapping": "modeled via reload_us per shot",
            "gate_time_1q_ns": 100_000.0,
            "gate_time_2q_ns": 400_000.0,
            "gate_time_ns_used_for_depth": 400_000.0,
            "subroutines": {
                "reload_us": 1_000_000.0,
                "per_shot_reload": 1.0,
            },
        },
    )


def rigetti_ankaa_node() -> DQCProviderNode:
    return DQCProviderNode(
        key="rigetti_ankaa",
        label="Rigetti Ankaa-3",
        qubits=82,
        dqc_model=IBMDQCModel(
            subjob_overhead_s=2.0,  # assumption
            rep_delay_us=250.0,  # assumption
            circuit_len_us=0.0,
            gate_time_ns=200.0,
            gate_time_1q_ns=50.0,
            gate_time_2q_ns=200.0,
            subroutines=DQCSubroutineModel(),  # no explicit subroutines modeled
        ),
        notes=(
            "Qubit count from Rigetti Ankaa-3 public spec. "
            "Gate timing and overheads are assumptions (not published in QCS docs)."
        ),
        sources={
            "qubits": "https://www.rigetti.com/",
            "gate_times_not_published": "https://docs.rigetti.com/qcs/faq",
        },
        assumptions={
            "subjob_overhead_s": 2.0,
            "rep_delay_us": 250.0,
            "gate_time_1q_ns": 50.0,
            "gate_time_2q_ns": 200.0,
            "gate_time_ns_used_for_depth": 200.0,
            "depth_mapping": "Assumed superconducting layer time proxy",
            "subroutines": "No explicit shuttling/split/merge modeled for Rigetti",
        },
    )


__all__ = [
    "Node",
    "HCUNode",
    "ControlModel",
    "ControlRuntimeModel",
    "DWaveQAModel",
    "QAProviderNode",
    "DQCSubroutineModel",
    "IBMDQCModel",
    "DQCProviderNode",
    "dwave_default_node",
    "ibm_default_node",
    "ionq_aria_node",
    "quantinuum_h2_node",
    "quera_gemini_node",
    "rigetti_ankaa_node",
    "ClassicalRuntimeModel",
    "StageRuntimeModel",
]
