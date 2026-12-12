use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

use serde_json::Value;

use crate::api::{
    NativeConfig, NativeJobSpec, NativePlanningJobFact, NativePlanningManifest,
    NativeRuntimeConfig, NativeStageTask,
};
use crate::engine_v2::foundation::{
    limits::CanonicalSignatureSink, ArrivalDrawKindV1, ArrivalRandomKeyV1, CohortId, DurationTick,
    EngineV2Error, JobId, LaneId, RandomAlgorithm, RandomOracle, ResourceId, TemplateId, Tick,
};
use crate::engine_v2::qec::{QecBinding, QecBufferBinding, QecProcessTemplate, QecProfile};
use crate::engine_v2::resource::{
    BatchDemand, BufferOverflowPolicy, CandidateClass, CapacityVector, PartitionSpec,
    ResourceCatalog, ResourceClass, ResourceDemand, RouteEndpointId, RouteLink, RouteLinkId,
    RoutePolicy, WorkAmount,
};

use super::stages::{BaseKind, StageKind};
use super::template::{
    AcquireTemplate, AdaptivePredicate, BranchResolver, ConditionalTemplate, DecisionSiteId,
    DqcOwnershipLifecycle, LoopTemplate, NodeTemplate, OperationIterationPartition,
    OperationScheduling, OperationTemplate, OperationTraceDescriptor, OwnershipTemplate,
    Probability, Program, QualityLoadSheddingDecision, ReleaseTemplate, ResourceEligibility,
    SequenceTemplate, SpawnSpec, SpawnTemplate, TransferTemplate,
};

mod arrival;
mod builder;
mod cutting_model;
mod expansion;
mod model;
mod planning;
mod profile;
mod qec;
mod runtime;
mod scheduling;
mod source;
mod validation;

pub use arrival::{
    ArrivalAuthority, ArrivalProcessV1, DqcAllocationProfile, JobArrival, KeyedArrivalProcessV1,
    LegacyArrivalReplayV1, Mmpp2ArrivalParamsV1, PoissonArrivalParamsV1, SourceF64,
};
pub use builder::lower_native_jobs;
use builder::{arrival_authority_from_source, planning_source_authority};
pub(crate) use cutting_model::{cutting_profile, derive_cutting_facts};
use expansion::{
    apply_fragmented_operation_contract, apply_spawn_child_jobs_operation_contract,
    compilation_chain_ordinals, cutting_source_is_active, cutting_spawn_child_count,
    fragmented_cutting_active, lower_compilation_cache_decisions, lower_cutting_source_contract,
    lower_fragmented_cutting, lower_qem_calibration_decisions, lower_spawn_child_jobs_cutting,
    probability_from_f64, qec_full_stage_runtime, qem_calibration_groups,
    quality_continuation_start, source_template_ordinal, spawn_child_jobs_cutting_active,
    task_source_contract, AllocatedQualityLoadShedding, CompilationCacheLowering, PreparedJob,
    PreparedQualityLoadShedding, PreparedTask,
};
pub use model::{LoweredProgram, LoweringMappings};
use planning::{order_planning_batches, plan_batches_ffd, planning_ranks, PlanningSourceAuthority};
pub use planning::{
    PlanningAuthority, PlanningCaps, PlanningJobFact, PlanningManifest, PlanningRule,
};
use profile::{canonical_arrival_mode, parse_legacy_arrival_tick};
pub use profile::{DeviceProfile, ProfileCatalog, RouteMode, RouteProfile, TaskRouteDescriptor};
use qec::{
    allocate_qec_buffer_resources, lower_qec_profile, next_unallocated_resource, qec_enabled,
    qec_replaces_flat_stage_source,
};
#[cfg(test)]
use runtime::try_append_usize;
use runtime::{
    append_bytes, append_json_value, append_repeat_counts, append_route_descriptor, append_string,
    append_usize, append_value_map, gb_to_bytes, json_path, ordered_map, validate_runtime,
};
#[cfg(test)]
use runtime::{RuntimeFeature, RuntimeFloatDomain, RUNTIME_FLOAT_SPECS};
use scheduling::{
    allocate_template_id, checked_bandwidth, controller_batch_cost, controller_batch_enabled,
    controller_batch_size, controller_batch_timeout, derive_operation_contract,
    dqc_service_contract, effective_partition_qubits, expected_resource_ids, extract_repeat_counts,
    increment_resource, next_synthetic_resource, optional_bool, ownership_contract,
    parse_task_route, resource_class, route_resource_id, set_followup_scheduling,
    validate_array_contracts, validate_arrivals, validate_partition_footprint,
    validate_route_descriptor, validate_route_metadata,
};
use source::{
    compilation_hit_duration, cutting_source_contract_from_metadata,
    validate_cutting_derived_facts_against_authority,
};
pub use source::{
    CircuitCuttingSchedulingMode, CircuitCuttingSegmentSourceContract,
    CircuitCuttingSourceContract, CompilationCacheSourceContract,
    CompilationGeneratedTaskSourceContract, JobSourceContract, QemCalibrationSourceContract,
    QualityGeneratedRole, QualityGeneratedTaskSourceContract, QualityLoadSheddingSourceContract,
    SourceCatalog, TaskSourceContract,
};
use validation::{
    build_resources, dqc_source_segments, same_dqc_segment_mode, source_is_dqc,
    validate_expanded_job_sequence, DqcSourceSegment,
};

const BYTES_PER_GB: f64 = 1_000_000_000.0;
const REPEAT_COUNT_KEYS: &[&str] = &[
    "dqc_num_circuits",
    "dqc_observable_groups_per_pub",
    "dqc_parameter_bindings_per_pub",
    "dqc_pub_count",
    "dqc_shots",
    "dqc_shots_per_pub",
    "dqc_total_shots",
    "qa_shots",
    "qec_rounds",
];
const ARRAY_CONTRACT_KEYS: &[&str] = &[
    "dqc_pubs",
    "dqc_resource_occupied_intervals",
    "qec_protected_lifetime_intervals",
];
const QUALITY_QA_STAGES: [&str; 4] = ["QA_CTRL_PROGRAM", "QA", "QA_CTRL_READOUT", "RECV_QA"];
const QUALITY_DQC_STAGES: [&str; 3] = ["SEND_DQC", "DQC_CTRL_STAGE", "DQC"];
const QUALITY_PROBE_STAGES: [&str; 3] = ["COMPILATION_ANALYZE", "CUT_SELECT", "QEM_CALIBRATE"];
const COMPILATION_STAGES: [&str; 3] = [
    "COMPILATION_ANALYZE",
    "COMPILATION_ROUTE",
    "COMPILATION_IR_TX",
];
const QEM_CALIBRATION_STAGES: [&str; 2] = ["QEM_CALIBRATE", "QEM_CALIB_TX"];
const CUTTING_PRE_STAGES: [&str; 3] = ["CUT_SELECT", "CUT_METADATA_TX", "CUT_PREPARE"];
const CUTTING_POST_STAGES: [&str; 2] = ["CUT_RESULT_TX", "CUT_RECONSTRUCT"];
const CUTTING_RUNTIME_AUTHORITY_KEY: &str = "cutting_runtime_authority";

#[cfg(test)]
#[path = "../tests/ir/lowering/unit.rs"]
mod tests;
