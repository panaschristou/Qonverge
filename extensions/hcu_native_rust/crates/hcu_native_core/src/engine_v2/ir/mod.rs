//! Executable intermediate representation and native-workload lowering.
//!
//! # Owns
//!
//! Immutable program templates, runtime instances, cursors, structural
//! descriptors and formulas, source contracts, and validated native lowering.
//!
//! # Depends on
//!
//! `foundation` primitives plus the resource and QEC contracts that executable
//! operations reference. Lowering consumes normalized public transport models.
//!
//! # Does not own
//!
//! Mutable global scheduler state, resource arbitration, QEC process state,
//! or accounting effects.
//!
//! # Extension points
//!
//! New operation kinds begin in `template`, materialization behavior belongs in
//! `cursor`, structural identity belongs in `structural`, and normalized input
//! conversion belongs in `lowering`. Every executable addition needs a stable
//! normalized signature and explicit source-closure validation.

mod cursor;
mod instance;
mod lowering;
mod qec;
mod stages;
pub(crate) mod structural;
mod template;

pub use crate::engine_v2::foundation::InstanceStatus;
#[cfg(test)]
pub(in crate::engine_v2) use cursor::set_legacy_operation_projection_control_for_test;
pub(crate) use cursor::{
    validate_structural_leaf_selectors, validate_structural_path_endpoint,
    validate_structural_path_endpoint_in_validated_program, MaterializationChunk, SpawnFamilyPlan,
};
pub use cursor::{
    BranchChoice, CursorState, InstanceIdAllocator, MaterializationAction, MaterializationBlock,
};
pub use instance::RuntimeInstance;
pub(crate) use lowering::{cutting_profile, derive_cutting_facts};
pub use lowering::{
    lower_native_jobs, ArrivalAuthority, ArrivalProcessV1, CircuitCuttingSchedulingMode,
    CircuitCuttingSegmentSourceContract, CircuitCuttingSourceContract,
    CompilationCacheSourceContract, CompilationGeneratedTaskSourceContract, DeviceProfile,
    DqcAllocationProfile, JobArrival, JobSourceContract, KeyedArrivalProcessV1,
    LegacyArrivalReplayV1, LoweredProgram, LoweringMappings, Mmpp2ArrivalParamsV1,
    PlanningAuthority, PlanningCaps, PlanningJobFact, PlanningManifest, PlanningRule,
    PoissonArrivalParamsV1, ProfileCatalog, QemCalibrationSourceContract, QualityGeneratedRole,
    QualityGeneratedTaskSourceContract, QualityLoadSheddingSourceContract, RouteMode, RouteProfile,
    SourceCatalog, SourceF64, TaskRouteDescriptor, TaskSourceContract,
};
pub use template::{
    AcquireTemplate, AdaptivePredicate, BarrierTemplate, BranchResolver, ConditionalTemplate,
    DecisionSiteId, DqcOwnershipLifecycle, ForkTemplate, JoinTemplate, LoopBound, LoopTemplate,
    NodeTemplate, OperationIterationPartition, OperationScheduling, OperationTemplate,
    OperationTraceDescriptor, OwnershipTemplate, Probability, Program, QualityLoadSheddingDecision,
    ReleaseTemplate, ResourceEligibility, RetryTemplate, SequenceTemplate, SpawnSpec,
    SpawnTemplate, TransferTemplate, WindowTemplate,
};

#[cfg(test)]
#[path = "../tests/ir/unit/mod.rs"]
mod tests;
