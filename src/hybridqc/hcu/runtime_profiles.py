"""Runtime profile models for HCU devices and controller paths."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, ClassVar, Optional, Tuple


@dataclass
class ControlRuntimeModel:
    """Control-plane runtime model for QA/DQC controllers and QEC sub-stages."""

    controller_provider: str = "generic"
    control_variant: str = "host_relay"
    qa_result_mode: str = "classified"
    dqc_result_mode: str = "classified"
    qa_result_payload_scale: Optional[float] = None
    dqc_result_payload_scale: Optional[float] = None
    dqc_ctrl_stage_extra_s: float = 0.0
    dqc_ctrl_postprocess_s: Optional[float] = None

    qa_ctrl_program_s: Optional[float] = None
    qa_ctrl_readout_s: Optional[float] = None
    qa_ctrl_readout_per_shot_s: Optional[float] = None
    dqc_ctrl_stage_s: Optional[float] = None
    dqc_ctrl_readout_s: float = 0.0
    qec_ctrl_readout_s: Optional[float] = None
    qec_decode_s: Optional[float] = None
    qec_ctrl_apply_s: Optional[float] = None

    _CONTROL_VARIANTS: ClassVar[Tuple[str, ...]] = (
        "host_relay",
        "controller_processing",
        "ctrl_to_ctrl",
        "cryo_edge_controller",
        "hierarchical_controller_mesh",
        "qpu_direct",
        "full_bypass",
    )
    _RESULT_MODES: ClassVar[Tuple[str, ...]] = ("classified", "kerneled", "raw")

    def normalize_control_variant(self) -> str:
        variant = self.control_variant.strip().lower()
        aliases = {
            "host_signal_relay": "host_relay",
            "host_signaling": "host_relay",
            "ctrl_processing": "controller_processing",
            "controller_compute": "controller_processing",
            "ctrl_fast": "ctrl_to_ctrl",
            "cryo_edge": "cryo_edge_controller",
            "hierarchical_mesh": "hierarchical_controller_mesh",
            "controller_mesh": "hierarchical_controller_mesh",
        }
        variant = aliases.get(variant, variant)
        if variant not in self._CONTROL_VARIANTS:
            raise ValueError(f"Unsupported control_variant '{self.control_variant}'")
        return variant

    def normalize_result_mode(self, mode: str) -> str:
        m = mode.strip().lower()
        aliases = {
            "classified_bits": "classified",
            "avg_kerneled": "kerneled",
            "iq": "raw",
            "raw_iq": "raw",
        }
        m = aliases.get(m, m)
        if m not in self._RESULT_MODES:
            raise ValueError(f"Unsupported control result mode '{mode}'")
        return m

    def validate(self) -> None:
        self.normalize_control_variant()
        self.normalize_result_mode(self.qa_result_mode)
        self.normalize_result_mode(self.dqc_result_mode)
        if self.qa_result_payload_scale is not None and self.qa_result_payload_scale <= 0.0:
            raise ValueError("qa_result_payload_scale must be > 0")
        if self.dqc_result_payload_scale is not None and self.dqc_result_payload_scale <= 0.0:
            raise ValueError("dqc_result_payload_scale must be > 0")
        if self.dqc_ctrl_stage_extra_s < 0.0:
            raise ValueError("dqc_ctrl_stage_extra_s must be >= 0")
        if self.dqc_ctrl_postprocess_s is not None and self.dqc_ctrl_postprocess_s < 0.0:
            raise ValueError("dqc_ctrl_postprocess_s must be >= 0")

    def control_link_mode(self) -> str:
        variant = self.normalize_control_variant()
        if variant in ("ctrl_to_ctrl", "hierarchical_controller_mesh"):
            return "ctrl_fast"
        if variant == "qpu_direct":
            return "qpu_direct"
        if variant == "full_bypass":
            return "full_bypass"
        return "none"

    def _variant_stage_extra_s(self) -> float:
        variant = self.normalize_control_variant()
        # Cryogenic edge controllers reduce host-controller turnaround.
        if variant == "cryo_edge_controller":
            return -0.2e-6
        # Hierarchical controller mesh introduces controller coordination work.
        if variant == "hierarchical_controller_mesh":
            return 1.2e-6
        return 0.0

    def _mode_payload_scale(self, mode: str) -> float:
        m = self.normalize_result_mode(mode)
        # Baseline is controller-discriminated/classified results.
        # Kerneled/raw levels produce larger payloads than classified bits.
        # Exact expansion depends on backend/result schema, so this uses
        # conservative relative scaling for runtime simulation.
        if m == "classified":
            return 1.0
        if m == "kerneled":
            return 4.0
        return 16.0

    def qa_result_bytes(self, qa_out_bytes: int) -> int:
        if self.qa_result_payload_scale is not None:
            scale = self.qa_result_payload_scale
        else:
            scale = self._mode_payload_scale(self.qa_result_mode)
        return max(0, int(round(max(0, qa_out_bytes) * scale)))

    def dqc_result_bytes(self, dqc_out_bytes: int) -> int:
        if self.dqc_result_payload_scale is not None:
            scale = self.dqc_result_payload_scale
        else:
            scale = self._mode_payload_scale(self.dqc_result_mode)
        return max(0, int(round(max(0, dqc_out_bytes) * scale)))

    def qa_ctrl_program_time_s(self, qa_model: "DWaveQAModel") -> float:
        if self.qa_ctrl_program_s is not None:
            return self.qa_ctrl_program_s
        return qa_model.program_time_s()

    def qa_ctrl_readout_time_s(self, qa_model: "DWaveQAModel", shots: int) -> float:
        if self.qa_ctrl_readout_per_shot_s is not None:
            return max(0, shots) * self.qa_ctrl_readout_per_shot_s
        if self.qa_ctrl_readout_s is not None:
            return self.qa_ctrl_readout_s
        return qa_model.readout_time_s(shots)

    def dqc_ctrl_stage_time_s(self, dqc_model: "IBMDQCModel") -> float:
        if self.dqc_ctrl_stage_s is not None:
            base = self.dqc_ctrl_stage_s
        else:
            base = dqc_model.subjob_overhead_s
        return max(0.0, base + self._variant_stage_extra_s() + self.dqc_ctrl_stage_extra_s)

    def dqc_ctrl_readout_time_s(self) -> float:
        base = max(0.0, self.dqc_ctrl_readout_s)
        variant = self.normalize_control_variant()
        if variant == "cryo_edge_controller":
            if self.dqc_ctrl_postprocess_s is not None:
                return base + self.dqc_ctrl_postprocess_s
            return base + 0.3e-6
        if variant == "hierarchical_controller_mesh":
            if self.dqc_ctrl_postprocess_s is not None:
                return base + self.dqc_ctrl_postprocess_s
            return base + 1.3e-6
        if variant != "controller_processing":
            return base
        # IBM dynamic-circuit control flow documents sub-microsecond generated
        # control-instruction latency; model this as default controller-local
        # post-processing when explicit timing is not provided.
        if self.dqc_ctrl_postprocess_s is not None:
            return base + self.dqc_ctrl_postprocess_s
        return base + 0.6e-6

    def qec_ctrl_readout_time_s(self, qec_cfg: Optional[Any]) -> float:
        if self.qec_ctrl_readout_s is not None:
            return self.qec_ctrl_readout_s
        if qec_cfg is None:
            return 0.0
        return float(getattr(qec_cfg, "ctrl_readout_s", 0.0))

    def qec_decode_time_s(self, qec_cfg: Optional[Any]) -> float:
        if self.qec_decode_s is not None:
            return self.qec_decode_s
        if qec_cfg is None:
            return 0.0
        return float(getattr(qec_cfg, "decode_s", 0.0))

    def qec_ctrl_apply_time_s(self, qec_cfg: Optional[Any]) -> float:
        if self.qec_ctrl_apply_s is not None:
            return self.qec_ctrl_apply_s
        if qec_cfg is None:
            return 0.0
        return float(getattr(qec_cfg, "ctrl_apply_s", 0.0))


@dataclass
class DWaveQAModel:
    program_us: float = 17_700.0
    anneal_us: float = 20.0
    readout_us: float = 50.0
    delay_us: float = 20.6

    def program_time_s(self) -> float:
        return self.program_us * 1e-6

    def per_sample_us(self) -> float:
        return self.anneal_us + self.readout_us + self.delay_us

    def exec_time_s(self, shots: int) -> float:
        return shots * (self.anneal_us + self.delay_us) * 1e-6

    def readout_time_s(self, shots: int) -> float:
        return shots * self.readout_us * 1e-6

    def job_time_s(self, shots: int) -> float:
        return (self.program_us + shots * self.per_sample_us()) * 1e-6


@dataclass
class DQCSubroutineModel:
    """Optional device-specific subroutine overheads for DQC execution."""

    # Trapped-ion/QCCD style operations
    shuttle_us: float = 0.0
    split_us: float = 0.0
    merge_us: float = 0.0
    reorder_us: float = 0.0

    # Neutral-atom / mid-circuit control style operations
    measure_us: float = 0.0
    reset_us: float = 0.0
    feedback_us: float = 0.0
    reload_us: float = 0.0

    # Scaling factors
    per_depth_shuttles: float = 0.0
    per_depth_reorders: float = 0.0
    per_circuit_splits: float = 0.0
    per_circuit_merges: float = 0.0
    per_shot_measure: float = 0.0
    per_shot_reset: float = 0.0
    per_shot_feedback: float = 0.0
    per_shot_reload: float = 0.0

    fixed_circuit_overhead_us: float = 0.0

    def per_circuit_overhead_us(self, *, depth: int = 0) -> float:
        return (
            self.fixed_circuit_overhead_us
            + depth * (self.shuttle_us * self.per_depth_shuttles)
            + depth * (self.reorder_us * self.per_depth_reorders)
            + self.split_us * self.per_circuit_splits
            + self.merge_us * self.per_circuit_merges
        )

    def per_shot_overhead_us(self) -> float:
        return (
            self.measure_us * self.per_shot_measure
            + self.reset_us * self.per_shot_reset
            + self.feedback_us * self.per_shot_feedback
            + self.reload_us * self.per_shot_reload
        )


@dataclass
class IBMDQCModel:
    subjob_overhead_s: float = 2
    rep_delay_us: float = 250.0
    circuit_len_us: float = 80.0
    gate_time_ns: float = 100.0
    # gate_time_1q_ns/gate_time_2q_ns are used when circuit_model="gates".
    gate_time_1q_ns: float = 100.0
    gate_time_2q_ns: float = 100.0
    subroutines: Optional[DQCSubroutineModel] = None

    def job_time_s(
        self,
        num_circuits: int,
        shots: int,
        circuit_len_us: Optional[float] = None,
        per_circuit_overhead_us: float = 0.0,
        per_shot_overhead_us: float = 0.0,
    ) -> float:
        cl = self.circuit_len_us if circuit_len_us is None else circuit_len_us
        n_exec = num_circuits * shots
        per_exec_s = (self.rep_delay_us + cl + per_shot_overhead_us) * 1e-6
        per_circuit_s = per_circuit_overhead_us * 1e-6
        return self.subjob_overhead_s + n_exec * per_exec_s + num_circuits * per_circuit_s

    def exec_time_s(
        self,
        num_circuits: int,
        shots: int,
        circuit_len_us: Optional[float] = None,
        per_circuit_overhead_us: float = 0.0,
        per_shot_overhead_us: float = 0.0,
    ) -> float:
        cl = self.circuit_len_us if circuit_len_us is None else circuit_len_us
        n_exec = num_circuits * shots
        per_exec_s = (self.rep_delay_us + cl + per_shot_overhead_us) * 1e-6
        per_circuit_s = per_circuit_overhead_us * 1e-6
        return n_exec * per_exec_s + num_circuits * per_circuit_s

    def predicted_locked_s(
        self,
        num_circuits: int,
        shots: int,
        circuit_len_us: float,
        per_circuit_overhead_us: float = 0.0,
        per_shot_overhead_us: float = 0.0,
    ) -> float:
        n_exec = num_circuits * shots
        per_exec_s = (self.rep_delay_us + circuit_len_us + per_shot_overhead_us) * 1e-6
        per_circuit_s = per_circuit_overhead_us * 1e-6
        return self.subjob_overhead_s + n_exec * per_exec_s + num_circuits * per_circuit_s

    def circuit_len_us_from_depth(self, depth: int) -> float:
        return depth * (self.gate_time_ns * 1e-3)

    def circuit_len_us_from_gates(self, g1: int, g2: int) -> float:
        t1 = g1 * (self.gate_time_1q_ns * 1e-3)
        t2 = g2 * (self.gate_time_2q_ns * 1e-3)
        return t1 + t2

    def overheads_us(self, job: "JobSpec") -> Tuple[float, float]:
        if self.subroutines is None:
            return 0.0, 0.0
        depth = int(job.dqc_depth or 0)
        return (
            self.subroutines.per_circuit_overhead_us(depth=depth),
            self.subroutines.per_shot_overhead_us(),
        )


@dataclass
class ClassicalRuntimeModel:
    cpu_ops_per_s: float = 1.0e13
    gpu_ops_per_s: float = 6.7e13
    cpu_bytes_per_s: float = 1.0e11
    gpu_bytes_per_s: float = 9.0e11

    def ops_time_s(self, ops: float, device: str) -> float:
        return self.time_s(ops=ops, bytes_touched=0.0, device=device, overhead_s=0.0)

    def time_s(
        self,
        *,
        ops: float,
        bytes_touched: float,
        device: str,
        overhead_s: float = 0.0,
    ) -> float:
        if ops <= 0.0 and bytes_touched <= 0.0:
            return overhead_s
        if device == "GPU":
            compute = ops / self.gpu_ops_per_s if ops > 0.0 else 0.0
            mem = bytes_touched / self.gpu_bytes_per_s if bytes_touched > 0.0 else 0.0
        else:
            compute = ops / self.cpu_ops_per_s if ops > 0.0 else 0.0
            mem = bytes_touched / self.cpu_bytes_per_s if bytes_touched > 0.0 else 0.0
        return overhead_s + max(compute, mem)


@dataclass
class StageRuntimeModel:
    """
    Stage runtime model.

    Choice A (default): ops-based runtime + memory-bound term + fixed overhead.
    Choice B (optional): time-based runtime using t_*_cpu_s/t_*_gpu_s via host_model="time".
    """

    def stage_time_s(self, job, stage, device, runtime: ClassicalRuntimeModel, overhead_s: float) -> Optional[float]:
        if stage == "PRE":
            ops = job.pre_ops
        elif stage == "MID":
            ops = job.mid_ops
        elif stage == "TRANSFORM":
            ops = job.transform_ops
        elif stage == "POST":
            ops = job.post_ops
        else:
            return None
        if ops is None:
            return None
        return runtime.ops_time_s(ops, device) + overhead_s


__all__ = [
    "ControlRuntimeModel",
    "DWaveQAModel",
    "DQCSubroutineModel",
    "IBMDQCModel",
    "ClassicalRuntimeModel",
    "StageRuntimeModel",

]
