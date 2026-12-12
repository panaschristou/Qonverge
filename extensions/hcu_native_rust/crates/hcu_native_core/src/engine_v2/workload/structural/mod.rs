//! Track the individual members of a workload family from admission through retirement.
//! Each member receives its own resource decisions and completion events.

pub(crate) mod behavior_partition;
pub(crate) mod completion_locus;
pub(crate) mod contracts;
pub(crate) mod family;
pub(crate) mod formula;
pub(crate) mod recurrence;
pub(crate) mod resource_behavior;
pub(crate) mod sticky_binding;

// Preserve the established sibling names inside the structural implementation
// while exposing concise canonical module names to new code.
use family as structural_family;
use formula as structural_formula;
use recurrence as structural_recurrence;

// Structural owners historically lived directly below `engine_v2` and used
// their parent as a dependency prelude. Keep that surface explicit here.
use super::super::foundation::limits::{
    self, CanonicalSignatureSink, ConstructionContext, MaterializationLimits,
};
use super::super::foundation::{
    AdmissionRejection, ConstructionLimitKind, ControlCoordinate, CursorId, DurationTick,
    EngineV2Error, ExecutionPath, ExecutionScope, InstanceId, JobId, ResourceId, SequenceId,
    TemplateId, Tick,
};
use super::super::ir;
use super::super::ir::{CursorState, Program};
use super::super::resource::{Allocation, ResourceCatalog, ResourceDemand};
use super::super::scheduler::{OwnershipKey, SchedulerState};

pub(crate) use family::{
    projected_structural_authority, resident_structural_authority, transient_structural_descriptor,
    StructuralAuthoritySource, StructuralFallbackStore, StructuralFamilyKey, StructuralFamilyStore,
};

pub use contracts::{StructuralFallbackEdit, StructuralFamilyEdit};
