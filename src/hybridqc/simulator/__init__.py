"""HybridQC simulation engine, policies, workloads, and runtime models."""

from importlib import import_module as _import_module

# Loading a workload type during subroutine initialization must not load the
# whole simulator, whose engine imports those same subroutines.
_EXPORTS = {
    "ABO": "hybridqc.simulator.policies.legacy",
    "ABOConfig": "hybridqc.simulator.policies.legacy",
    "CircuitCuttingConfig": "hybridqc.subroutines.circuit_cutting",
    "CompilationConfig": "hybridqc.subroutines.compilation",
    "DQCPlanCaps": "hybridqc.simulator.engine.planning",
    "DQC_ONLY_PIPELINE": "hybridqc.simulator.workloads.profiles",
    "FIFO": "hybridqc.simulator.policies.legacy",
    "FIFOPolicy": "hybridqc.simulator.policies",
    "FULL_PIPELINE": "hybridqc.simulator.workloads.profiles",
    "HCUGraphSim": "hybridqc.simulator.engine",
    "HCUGraphSimStep": "hybridqc.simulator.engine",
    "HCUSim": "hybridqc.simulator.engine.step_sim",
    "HOBA": "hybridqc.simulator.policies.legacy",
    "HOBAConfig": "hybridqc.simulator.policies.legacy",
    "JobSpec": "hybridqc.simulator.workloads.spec",
    "MMPP2Cfg": "hybridqc.simulator.workloads.arrivals",
    "MaxPressureCfg": "hybridqc.simulator.policies",
    "MaxPressurePolicy": "hybridqc.simulator.policies",
    "PlannedGMPCfg": "hybridqc.simulator.policies.legacy",
    "PlannedGMPPolicy": "hybridqc.simulator.policies.legacy",
    "PolicyFactory": "hybridqc.simulator.policies.legacy",
    "QA_ONLY_PIPELINE": "hybridqc.simulator.workloads.profiles",
    "QECConfig": "hybridqc.subroutines.qec",
    "QEMConfig": "hybridqc.subroutines.qem",
    "QualityModelBase": "hybridqc.subroutines.quality",
    "QpuBurst": "hybridqc.simulator.policies.legacy",
    "QpuBurstCfg": "hybridqc.simulator.policies.legacy",
    "SQF": "hybridqc.simulator.policies.legacy",
    "STAGES": "hybridqc.simulator.workloads.spec",
    "SimConfig": "hybridqc.simulator.engine",
    "SimKnobs": "hybridqc.simulator.engine.step_sim",
    "StepConfig": "hybridqc.simulator.engine",
    "TimeToTargetQualityModel": "hybridqc.subroutines.quality",
    "TimeoutBatchCfg": "hybridqc.simulator.policies.legacy",
    "TimeoutBatching": "hybridqc.simulator.policies.legacy",
    "WORKLOAD_PROFILES": "hybridqc.simulator.workloads.profiles",
    "WorkloadProfile": "hybridqc.simulator.workloads.profiles",
    "generate_mmpp2_arrivals": "hybridqc.simulator.workloads.arrivals",
    "generate_poisson_arrivals": "hybridqc.simulator.workloads.arrivals",
    "list_profiled_workloads": "hybridqc.simulator.workloads.profiles",
    "list_repo_workloads": "hybridqc.simulator.workloads.profiles",
    "make_mixed_workload_jobs": "hybridqc.simulator.workloads.profiles",
    "make_workload_jobs": "hybridqc.simulator.workloads.profiles",
    "order_dqc_batches": "hybridqc.simulator.engine.planning",
    "plan_dqc_batches_ffd": "hybridqc.simulator.engine.planning",
    "run_policy_once": "hybridqc.simulator.engine",
    "summarize_report": "hybridqc.simulator.engine.summary",
    "workload_stage_map": "hybridqc.simulator.workloads.profiles",
}

__all__ = list(_EXPORTS)


def __getattr__(name: str):
    module = _EXPORTS.get(name)
    if module is None:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    value = getattr(_import_module(module), name)
    globals()[name] = value
    return value


def __dir__() -> list[str]:
    return sorted(set(globals()) | set(__all__))
