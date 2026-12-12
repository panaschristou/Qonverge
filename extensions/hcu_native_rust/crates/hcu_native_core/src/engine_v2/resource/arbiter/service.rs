//! Resource-catalog service orchestration.
//!
//! The child modules coordinate ordinary execution, batch lifecycle, and timeout authority while
//! returning catalog operations to the scheduler's transaction layer. Test-only corruption hooks
//! remain isolated from production ownership.

use super::{
    resource_operation_invariant, validate_ownership_bundle_shape, ActiveBatchReceipt, Allocation,
    AllocationId, BTreeMap, BTreeSet, BatchCompletionAnchor, BatchDiscipline,
    BatchFormationWitness, BatchMemberStatus, BatchMemberView, BatchTimeoutEvent, CapacityVector,
    EngineV2Error, InstanceId, InstanceStatus, LogicalOpId, OwnershipBundleShapeContext,
    OwnershipTemplate, PreparedResourceAdvance, PreparedResourceAdvanceAuthority, ResourceArbiter,
    ResourceBundleOperation, ResourceCatalog, ResourceDelta, ResourceDemand, ResourceEffect,
    ResourceId, ResourceOperationKind, ResourceOperationOutcome, SmallVec, Tick, WindowId,
};

mod batch;
mod execution;
#[cfg(test)]
mod test_support;
mod timeout;
