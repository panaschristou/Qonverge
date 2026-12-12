use std::collections::{BTreeMap, BTreeSet, HashMap};

use serde_json::{json, Value};

use crate::{
    api::{
        NativeArrivalReplayEntry, NativeConfig, NativeEdgeSpec, NativeGraphSpec, NativeJobSpec,
        NativeNodeSpec, NativePolicyConfig, NativeRuntimeConfig, NativeSimConfig, NativeStageTask,
        NativeSummary, RawJobSpec,
    },
    engine_v2::{
        build_native_summary, lower_native_jobs, AdaptivePredicate, ArrivalAuthority,
        ArrivalProcessV1, BoundaryReason, BranchResolver, CandidateClass, CapacityVector,
        CircuitCuttingSchedulingMode, DurationTick, EngineV2Error, EventPayload, JobId,
        LoweredProgram, NativeSchedulerDiagnostics, NodeTemplate, PlanningAuthority, Probability,
        ResourceCatalog, ResourceClass, ResourceEligibility, ResourceId, ResourceSummaryMetadata,
        RouteMode, ScheduledEvent, SchedulerState, SequenceId, SourceF64, SpawnSpec, Tick,
        WorkAmount,
    },
    ingress::raw_jobs::lower_raw_jobs,
};

macro_rules! task {
    ($stage:expr, $device:expr, $duration:expr, $memory:expr, $qubits:expr,
     $payload:expr, $stage_id:expr, $base_id:expr, $metadata:expr $(,)?) => {
        NativeStageTask {
            stage: $stage.to_string(),
            device: $device.to_string(),
            duration_s: $duration,
            mem_gb: $memory,
            qubits: $qubits,
            payload_bytes: $payload,
            stage_id: $stage_id,
            device_base_id: $base_id,
            meta: $metadata,
        }
    };
}

use super::fixtures as engine_fixtures;

mod arrivals;
mod base;
mod compilation_quality;
mod cutting;
mod differential;
mod dqc_routes;
mod fixtures;
mod planning;
mod public_executor;
mod validation;

pub(in crate::engine_v2::tests) fn public_qec_workload(
    mode: &str,
) -> (NativeConfig, Vec<NativeJobSpec>) {
    let mut source = fixtures::protected_mode_config(mode);
    source.runtime.qec.rounds = 97;
    source.runtime.qec.window_rounds = 5;
    source.runtime.qec.overlap_rounds = 2;
    source.runtime.qec.commit_delay_rounds = 2;
    source.runtime.qec.parallel_windows = 3;
    source.runtime.qec.backlog_limit = 4;
    source.runtime.qec.code_family = "surface_rotated".to_string();
    source.runtime.qec.code_distance = 5;
    source.runtime.qec.decode_device = "DQC_CTRL".to_string();
    source.runtime.qec.ctrl_readout_s = 0.5e-6;
    source.runtime.qec.ctrl_apply_s = 0.25e-6;
    source.runtime.qec.syndrome_bytes = 256;
    source.runtime.qec.feedback_bytes = 64;
    source.runtime.qec.decode_scale = 1.0;
    source.runtime.qec.transfer_scale = 1.0;
    source.runtime.qec.controller_scale = 1.0;
    source.runtime.qec.calibrated_decode_intercept_s = 1.0e-6;
    if mode == "partitioned_exclusive" {
        source.sim.dqc_partition_count = 2;
        source.sim.dqc_partition_qubits = 63;
    }
    let jobs = vec![
        fixtures::four_stage_job(1, 0.0),
        fixtures::four_stage_job(2, 1.0e-6),
        fixtures::four_stage_job(3, 1.0e-6),
    ];
    (source, jobs)
}
