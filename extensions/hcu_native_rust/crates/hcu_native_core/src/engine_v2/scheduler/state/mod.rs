mod batch_provenance;
mod binding;
mod commit;
mod edit_projection;
mod executable;
mod indexes;
#[cfg(test)]
#[path = "../../tests/support/state_instrumentation.rs"]
mod instrumentation;
mod invariants;
#[cfg(test)]
use executable::generic_prepared_admission_executable_index_control_enabled;
#[cfg(test)]
pub(in crate::engine_v2) use executable::set_generic_prepared_admission_executable_index_control_for_test;
use executable::PreflightedExecutableIndexes;
use indexes::{append_scalar_claim_transition, ScalarSequenceClaims, SequenceClaimProjection};
pub(crate) use indexes::{
    InstanceFrontierIndex, OwnershipLookupIndex, ReadyResourceIndex, RunningPublicQueueIndex,
    ScalarSequenceOccupancyIndex, SchedulerChoiceFrontier, SchedulerChoiceFrontierAuthority,
};
#[cfg(test)]
pub(crate) use instrumentation::{
    begin_compact_admission_phase_profile, finish_compact_admission_phase_profile,
    record_policy_ready_visits, record_scheduler_preflight_footprint,
    reset_scheduler_lookup_footprint, reset_scheduler_preflight_footprint,
    scheduler_lookup_footprint, scheduler_preflight_footprint,
    set_scalar_claim_projection_tracking, CompactAdmissionProfilePhase,
    SchedulerPreflightFootprint,
};
#[cfg(test)]
use instrumentation::{
    begin_generic_delta_preflight_profile, finish_generic_delta_preflight_profile,
    record_scalar_claim_projection, record_scheduler_lookup_footprint,
    SCHEDULER_SIGNATURE_CALL_COUNT,
};
mod lookup;
pub(crate) mod model;
mod preflight;
mod projection;
mod queue_identity;
mod runtime;
mod signature;
mod snapshot;
mod stores;
mod summary_view;
#[cfg(test)]
#[path = "../../tests/scheduler/state.rs"]
mod tests;

pub use crate::engine_v2::foundation::queue::{
    BatchQueueOrigin, PublicQueueOrigin, QueueIdentity, SourceQueueOrigin,
};
pub use crate::engine_v2::resource::BatchTraceDescriptor;
use batch_provenance::validate_batch_receipt_closure;
pub use batch_provenance::{
    BatchCompletionDependency, BatchCompletionDependencyKey, BatchCompletionIssuance,
    BatchCompletionIssuanceMember, BatchFormationKey, BatchFormationProvenance,
};
#[cfg(test)]
use edit_projection::projected_edit_ref;
use edit_projection::{
    commit_change, commit_map_edits, preflight_change, preflight_map_edits, projected_edit_value,
    transition_target,
};
pub use model::{OwnershipKey, OwnershipRecord, ReadyEntry, RunningEntry, SchedulerState};
use queue_identity::{
    source_origin_matches_runtime_coordinate, source_queue_matches_ownership_claim,
    source_queue_matches_runtime, SequenceDomainValidator,
};
pub use stores::{
    BatchCompletionAnchorStore, BatchCompletionDependencyStore, BatchCompletionIssuanceStore,
    BatchFormationStore, CursorStore, InstanceStore, OwnershipStore, ReadyStore, RunningStore,
};

/// Borrowed canonical identity surfaces used to build or project derived dense
/// executor indexes without granting those indexes semantic authority.
pub(crate) struct DenseCanonicalIdentityView<'a> {
    pub(crate) cursors: &'a CursorStore,
    pub(crate) instances: &'a InstanceStore,
    pub(crate) ready: &'a ReadyStore,
    pub(crate) running: &'a RunningStore,
    pub(crate) ownerships: &'a OwnershipStore,
    pub(crate) batch_formations: &'a BatchFormationStore,
    pub(crate) batch_completion_anchors: &'a BatchCompletionAnchorStore,
    pub(crate) batch_completion_issuances: &'a BatchCompletionIssuanceStore,
    pub(crate) batch_completion_dependencies: &'a BatchCompletionDependencyStore,
}

impl SchedulerState {
    pub(crate) fn dense_canonical_identity_view(&self) -> DenseCanonicalIdentityView<'_> {
        DenseCanonicalIdentityView {
            cursors: &self.cursors,
            instances: &self.instances,
            ready: &self.ready,
            running: &self.running,
            ownerships: &self.ownerships,
            batch_formations: &self.batch_formations,
            batch_completion_anchors: &self.batch_completion_anchors,
            batch_completion_issuances: &self.batch_completion_issuances,
            batch_completion_dependencies: &self.batch_completion_dependencies,
        }
    }
}

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

use super::kernel::{
    CompactScalarAdmissionTransaction, PreparedAdmissionReceipt, PreparedAdmissionResource,
    SealedCompletionReceipt,
};
use super::limits::MaterializationLimits;
use super::structural_family::{
    preflight_structural_authority_edits, StructuralAuthorityPreflight, StructuralFallbackStore,
};
use super::structural_formula::StructuralFamilyDescriptor;
use super::structural_recurrence::StructuralRecurrencePreflight;
use super::{
    projected_structural_authority,
    transient_structural_descriptor as journal_structural_descriptor, AccountingLedger,
    ActiveBatchReceipt, Allocation, AllocationId, BatchMemberView, BufferedTraceSink, CohortId,
    ConstructionContext, CursorId, CursorState, DurationTick, EngineV2Error, EventFrontier,
    ExecutionScope, InstanceId, InstanceStatus, JobId, LogicalOpId, NodeTemplate,
    OwnershipTemplate, PlanningAuthority, Program, QecStore, ResourceBindingKey,
    ResourceBundleOperation, ResourceCatalog, ResourceEligibility, ResourceId, RuntimeInstance,
    ScheduledEvent, SequenceId, SequenceRange, StructuralBindingProvenance, StructuralFamilyKey,
    StructuralFamilyStore, StructuralLifecycleWitness, StructuralRecurrenceStore,
    StructuralStickyBindingStore, TemplateId, Tick, TraceConfig, TracePlan, TraceSink,
    TransitionDelta, ValueChange, WindowId, WorkAmount,
};

pub(super) struct PreflightedStateDelta {
    trace_plan: TracePlan,
    scalar_commit: Option<PreflightedScalarState>,
    applying: bool,
}

/// Opaque, value-owning commit prerequisites for a delta produced and sealed by the kernel.
///
/// The kernel seals this value with the exact delta that produced it. The retained scheduler
/// frontier rejects delayed replay, while the owned preflight result keeps every fallible
/// prerequisite required by the sealed transaction kind ahead of authoritative mutation.
/// Prerequisite families omitted by a specialized receipt are proven absent by that kind's
/// exhaustive kernel-side shape guard.
pub(in crate::engine_v2::scheduler) struct PreparedKernelCommit {
    preflighted: PreflightedStateDelta,
    executor: PreparedKernelExecutor,
    scheduler_choice_frontier: SchedulerChoiceFrontierAuthority,
    scheduler_choice_generation: u128,
    planned_at: Tick,
    next_instance: InstanceId,
    next_sequence: SequenceId,
    next_queue_sequence: SequenceId,
    topology_epoch: u64,
    random_seed_authority: u64,
    program_revision: u64,
}

#[derive(Clone, Copy)]
enum PreparedKernelExecutor {
    Generic,
    SealedCompletion,
    PlannerIssuedCompletion,
    SealedMaterialization,
}

#[derive(Clone, Copy)]
pub(in crate::engine_v2::scheduler) enum PreparedKernelTransactionKind {
    Completion,
    Materialization,
}

pub(super) struct PreflightedScalarState {
    executable_indexes: PreflightedExecutableIndexAuthority,
    scheduler_choice_authority: ValueChange<u128>,
    running_allocation_count: usize,
    ownership_allocation_count: usize,
}

enum PreflightedExecutableIndexAuthority {
    Owned(PreflightedExecutableIndexes),
}

impl PreflightedScalarState {
    fn new(
        executable_indexes: PreflightedExecutableIndexes,
        scheduler_choice_authority: ValueChange<u128>,
        running_allocation_count: usize,
        ownership_allocation_count: usize,
    ) -> Self {
        Self {
            executable_indexes: PreflightedExecutableIndexAuthority::Owned(executable_indexes),
            scheduler_choice_authority,
            running_allocation_count,
            ownership_allocation_count,
        }
    }
}

impl PreflightedExecutableIndexAuthority {
    fn as_ref(&self) -> &PreflightedExecutableIndexes {
        match self {
            Self::Owned(indexes) => indexes,
        }
    }

    fn into_owned(self) -> PreflightedExecutableIndexes {
        match self {
            Self::Owned(indexes) => indexes,
        }
    }
}

impl PreflightedStateDelta {
    fn scalar(
        trace_plan: TracePlan,
        scalar_commit: PreflightedScalarState,
        applying: bool,
    ) -> Self {
        Self {
            trace_plan,
            scalar_commit: Some(scalar_commit),
            applying,
        }
    }

    fn scalar_allocation_counts(&self) -> Option<(usize, usize)> {
        self.scalar_commit.as_ref().map(|commit| {
            (
                commit.running_allocation_count,
                commit.ownership_allocation_count,
            )
        })
    }

    fn into_parts(self, applying: bool) -> (TracePlan, Option<PreflightedScalarState>) {
        debug_assert_eq!(
            self.applying, applying,
            "preflighted state delta used in the wrong direction"
        );
        (self.trace_plan, self.scalar_commit)
    }
}

impl PreparedKernelCommit {
    fn new(state: &SchedulerState, preflighted: PreflightedStateDelta) -> Self {
        Self::with_executor(state, preflighted, PreparedKernelExecutor::Generic)
    }

    fn sealed_completion(state: &SchedulerState, preflighted: PreflightedStateDelta) -> Self {
        Self::with_executor(state, preflighted, PreparedKernelExecutor::SealedCompletion)
    }

    fn planner_issued_completion(
        state: &SchedulerState,
        preflighted: PreflightedStateDelta,
    ) -> Self {
        Self::with_executor(
            state,
            preflighted,
            PreparedKernelExecutor::PlannerIssuedCompletion,
        )
    }

    fn sealed_materialization(state: &SchedulerState, preflighted: PreflightedStateDelta) -> Self {
        Self::with_executor(
            state,
            preflighted,
            PreparedKernelExecutor::SealedMaterialization,
        )
    }

    fn with_executor(
        state: &SchedulerState,
        preflighted: PreflightedStateDelta,
        executor: PreparedKernelExecutor,
    ) -> Self {
        Self {
            preflighted,
            executor,
            scheduler_choice_frontier: state.scheduler_choice_frontier_authority(),
            scheduler_choice_generation: state.scheduler_choice_frontier_generation(),
            planned_at: state.now,
            next_instance: state.next_instance,
            next_sequence: state.next_sequence,
            next_queue_sequence: state.next_queue_sequence,
            topology_epoch: state.topology_epoch,
            random_seed_authority: state.random_seed_authority,
            program_revision: state.program.revision(),
        }
    }

    fn validate(&self, state: &SchedulerState) -> Result<(), EngineV2Error> {
        if !state.scheduler_choice_frontier_matches(
            &self.scheduler_choice_frontier,
            self.scheduler_choice_generation,
        ) || state.now != self.planned_at
            || state.next_instance != self.next_instance
            || state.next_sequence != self.next_sequence
            || state.next_queue_sequence != self.next_queue_sequence
            || state.topology_epoch != self.topology_epoch
            || state.random_seed_authority != self.random_seed_authority
            || state.program.revision() != self.program_revision
        {
            return Err(delta_invariant(
                "prepared kernel transaction construction authority is stale",
            ));
        }
        Ok(())
    }

    fn into_parts(self) -> (PreflightedStateDelta, PreparedKernelExecutor) {
        (self.preflighted, self.executor)
    }
}

/// Immutable reachability facts derived from one fully validated program revision.
#[derive(Clone, Debug)]
pub(crate) struct ProgramReachabilityCache {
    program_revision: u64,
    by_job: Arc<BTreeMap<JobId, BTreeSet<TemplateId>>>,
}

impl ProgramReachabilityCache {
    fn build(program: &Program) -> Result<Self, EngineV2Error> {
        Ok(Self {
            program_revision: program.revision(),
            by_job: Arc::new(program.reachable_templates_by_job()?),
        })
    }

    const fn is_for_revision(&self, program_revision: u64) -> bool {
        self.program_revision == program_revision
    }

    fn contains(&self, program_revision: u64, job: JobId, template: TemplateId) -> Option<bool> {
        if self.program_revision != program_revision {
            return None;
        }
        self.by_job
            .get(&job)
            .map(|reachable| reachable.contains(&template))
    }
}

fn duration_ticks(duration: DurationTick) -> Result<u128, EngineV2Error> {
    u128::try_from(duration.raw()).map_err(|_| EngineV2Error::NegativeTick(duration.raw()))
}

fn delta_invariant(message: &str) -> EngineV2Error {
    EngineV2Error::KernelInvariant {
        phase: "transition-delta",
        message: message.to_string(),
    }
}

fn executable_index_invariant(message: &str) -> EngineV2Error {
    EngineV2Error::KernelInvariant {
        phase: "executable-index",
        message: message.to_string(),
    }
}

fn append_bytes(bytes: &mut Vec<u8>, value: &[u8]) {
    bytes.extend_from_slice(&signature_len(value.len()).to_le_bytes());
    bytes.extend_from_slice(value);
}

fn append_allocation_signature(bytes: &mut Vec<u8>, allocation: &Allocation) {
    allocation.append_signature(bytes);
}

fn signature_len(value: usize) -> u64 {
    u64::try_from(value).expect("usize is representable in the u64 signature schema")
}
