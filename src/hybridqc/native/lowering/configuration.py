"""Top-level native request configuration lowering."""

from __future__ import annotations

import random
from collections.abc import Mapping
from typing import Any

from hybridqc.hcu.runtime_profiles import ControlRuntimeModel, DWaveQAModel, IBMDQCModel
from hybridqc.hcu.topology import HCUCompleteGraph
from hybridqc.modeling.grounding import GroundingContext
from hybridqc.modeling.simulation import normalize_dqc_allocation_mode
from hybridqc.subroutines.circuit_cutting import CircuitCuttingConfig
from hybridqc.subroutines.compilation import CompilationConfig
from hybridqc.subroutines.qec import QECConfig
from hybridqc.subroutines.qem import QEMConfig

from ..schema import (
    NativeConfig,
    NativePolicyConfig,
    NativeRuntimeConfig,
    NativeSchedulerConfig,
    NativeSimConfig,
)
from ..schema.ids import DEFAULT_SCHEMA_VERSION
from .graph import normalize_graph
from .planning import _dqc_model_authority, normalize_planning_config
from .quality import normalize_quality_config
from .subroutines import (
    normalize_arrival_config,
    normalize_compilation_config,
    normalize_cutting_config,
    normalize_qec_config,
    normalize_qem_config,
)


def normalize_sim_config(sim_cfg: Any) -> NativeSimConfig:
    return NativeSimConfig(
        horizon_s=float(getattr(sim_cfg, "horizon_s", 0.0)),
        seed=int(getattr(sim_cfg, "seed", 0)),
        dqc_allocation_mode=normalize_dqc_allocation_mode(
            str(getattr(sim_cfg, "dqc_allocation_mode", "monolithic_cohort"))
        ),
        dqc_partition_count=int(getattr(sim_cfg, "dqc_partition_count", 1)),
        dqc_partition_qubits=int(getattr(sim_cfg, "dqc_partition_qubits", 0)),
    )


def normalize_policy(
    policy: NativePolicyConfig | Mapping[str, object],
) -> NativePolicyConfig:
    if isinstance(policy, NativePolicyConfig):
        return policy
    if not isinstance(policy, Mapping):
        raise TypeError("policy must be NativePolicyConfig or a mapping with name and params")
    unknown = set(policy) - {"name", "params"}
    if unknown:
        raise ValueError(f"unknown policy fields: {sorted(unknown)}")
    name = str(policy.get("name", "")).strip()
    params = policy.get("params", {})
    if not name:
        raise ValueError("policy name must be non-empty")
    if not isinstance(params, Mapping):
        raise TypeError("policy params must be a mapping")
    return NativePolicyConfig(name=name, params=dict(params))


def build_native_config(
    *,
    graph: HCUCompleteGraph,
    sim_cfg: Any,
    policy: NativePolicyConfig | Mapping[str, object],
    qa_model: DWaveQAModel | None = None,
    dqc_model: IBMDQCModel | None = None,
    control_runtime: ControlRuntimeModel | None = None,
    compilation_cfg: CompilationConfig | None = None,
    qem_cfg: QEMConfig | None = None,
    cutting_cfg: CircuitCuttingConfig | None = None,
    qec_cfg: QECConfig | None = None,
    arrival_cfg: Any | None = None,
    quality_cfg: Any | None = None,
    planning_cfg: Any | None = None,
    scheduler_cfg: NativeSchedulerConfig | None = None,
    metadata: dict[str, Any] | None = None,
) -> NativeConfig:
    normalized_planning = normalize_planning_config(planning_cfg, dqc_model=dqc_model)
    if normalized_planning.enabled and normalized_planning.manifest is None:
        raise ValueError(
            "enabled planning requires a prepared planning manifest; call "
            "normalize_planning_config(..., jobs=..., dqc_model=...) once and reuse it"
        )
    if normalized_planning.enabled and dqc_model is None:
        raise ValueError("enabled planning requires dqc_model source authority")
    meta = dict(metadata or {})
    if "py_random_stream" not in meta:
        seed = int(getattr(sim_cfg, "seed", 0))
        rng = random.Random(seed)
        # Native runtime consumes Python-compatible uniform draws for runtime
        # decisions such as compilation cache hits and QA early-exit sampling.
        meta["py_random_stream"] = [float(rng.random()) for _ in range(16384)]
    if qa_model is not None and "qa_program_time_s" not in meta:
        meta["qa_program_time_s"] = float(qa_model.program_time_s())
    if dqc_model is not None and "dqc_subjob_overhead_s" not in meta:
        meta["dqc_subjob_overhead_s"] = float(dqc_model.subjob_overhead_s)
    if qa_model is not None and "qa_model" not in meta:
        meta["qa_model"] = {
            "program_us": float(qa_model.program_us),
            "anneal_us": float(qa_model.anneal_us),
            "readout_us": float(qa_model.readout_us),
            "delay_us": float(qa_model.delay_us),
        }
    if dqc_model is not None:
        dqc_authority = _dqc_model_authority(dqc_model)
        if normalized_planning.enabled:
            supplied_authority = meta.get("dqc_model")
            if supplied_authority is not None and supplied_authority != dqc_authority:
                raise ValueError("metadata dqc_model conflicts with planning dqc_model")
            meta["dqc_model"] = dqc_authority
        elif "dqc_model" not in meta:
            meta["dqc_model"] = dqc_authority
    if control_runtime is not None and "control_runtime" not in meta:
        meta["control_runtime"] = {
            "controller_provider": str(control_runtime.controller_provider),
            "control_variant": str(control_runtime.control_variant),
            "qa_result_mode": str(control_runtime.qa_result_mode),
            "dqc_result_mode": str(control_runtime.dqc_result_mode),
            "qa_result_payload_scale": control_runtime.qa_result_payload_scale,
            "dqc_result_payload_scale": control_runtime.dqc_result_payload_scale,
            "dqc_ctrl_stage_extra_s": float(control_runtime.dqc_ctrl_stage_extra_s),
            "dqc_ctrl_postprocess_s": control_runtime.dqc_ctrl_postprocess_s,
            "qa_ctrl_program_s": control_runtime.qa_ctrl_program_s,
            "qa_ctrl_readout_s": control_runtime.qa_ctrl_readout_s,
            "qa_ctrl_readout_per_shot_s": control_runtime.qa_ctrl_readout_per_shot_s,
            "dqc_ctrl_stage_s": control_runtime.dqc_ctrl_stage_s,
            "dqc_ctrl_readout_s": float(control_runtime.dqc_ctrl_readout_s),
            "qec_ctrl_readout_s": control_runtime.qec_ctrl_readout_s,
            "qec_decode_s": control_runtime.qec_decode_s,
            "qec_ctrl_apply_s": control_runtime.qec_ctrl_apply_s,
        }
    grounding = GroundingContext.from_config(sim_cfg)
    if grounding.enabled and "grounding" not in meta:
        meta["grounding"] = {
            "enabled": True,
            "seed": int(grounding.seed),
            "dense_manifest_rows": 0,
            "link_profiles": grounding.link_profiles,
            "machine_profiles": grounding.machine_profiles,
            "fault_profiles": grounding.fault_profiles,
            "link_profile_by_stage": grounding.link_profile_by_stage,
            "machine_profile_by_stage": grounding.machine_profile_by_stage,
            "machine_profile_by_resource": grounding.machine_profile_by_resource,
            "fault_profile_by_stage": grounding.fault_profile_by_stage,
            "fault_profile_by_resource": grounding.fault_profile_by_resource,
        }

    return NativeConfig(
        schema_version=DEFAULT_SCHEMA_VERSION,
        graph=normalize_graph(graph),
        sim=normalize_sim_config(sim_cfg),
        policy=normalize_policy(policy),
        runtime=NativeRuntimeConfig(
            compilation=normalize_compilation_config(compilation_cfg),
            qem=normalize_qem_config(qem_cfg),
            cutting=normalize_cutting_config(cutting_cfg),
            qec=normalize_qec_config(qec_cfg),
            arrival=normalize_arrival_config(arrival_cfg, sim_cfg),
            quality=normalize_quality_config(quality_cfg),
            planning=normalized_planning,
            scheduler=scheduler_cfg or NativeSchedulerConfig(),
        ),
        metadata=meta,
    )
