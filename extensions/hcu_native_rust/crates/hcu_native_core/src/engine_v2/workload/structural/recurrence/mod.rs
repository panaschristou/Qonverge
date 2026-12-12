use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

use super::completion_locus::{CompletionLocusTable, ResolvedCompletionOutcome};
use super::limits::MaterializationLimits;
use super::structural_family::StructuralSourceEnvelope;
use super::structural_formula::{StructuralDomain, StructuralFamilyDescriptor};
use super::{
    projected_structural_authority, resident_structural_authority, transient_structural_descriptor,
    Allocation, CanonicalSignatureSink, ConstructionContext, ControlCoordinate, CursorId,
    DurationTick, EngineV2Error, InstanceId, OwnershipKey, Program, ResourceId,
    StructuralAuthoritySource, StructuralFallbackEdit, StructuralFallbackStore,
    StructuralFamilyEdit, StructuralFamilyKey, StructuralFamilyStore, Tick,
};

pub use super::contracts::{
    StructuralCompletionTableEdit, StructuralContinuationEdit, StructuralLifecycleEdit,
    StructuralRecurrenceEdit,
};

mod commit;
mod completion;
mod edits;
mod helpers;
mod lifecycle;
mod planning;
mod ready;
mod retirement;
mod state;
mod store;
mod witness;

pub(crate) use store::StructuralRecurrencePreflight;

use helpers::{
    append_bytes, append_completion_outcome, append_resource_option, append_resources,
    canonical_resource_cycle, commit_count_delta, completion_table_in_journal, directed_endpoints,
    directional, project_count_delta, projected_continuation, projected_count, projected_lifecycle,
    projected_state, projected_table, recurrence_invariant, recurrence_state_in_journal,
    recurrence_validation, remove_recurrence_dependency, replace_resident_count,
    structural_descriptor_in_journal,
};
pub(crate) use ready::plan_same_base_ready_projection_runs;

const RECURRENCE_SCHEMA_VERSION: u16 = 1;
const COMPLETION_LOCUS_SCHEMA: &[u8; 4] = b"SCL1";

#[cfg(test)]
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct StructuralRecurrenceFootprint {
    pub sparse_set_clones: usize,
    pub full_sparse_validations: usize,
    pub interval_range_probes: usize,
    pub interval_candidates_examined: usize,
    pub resident_interval_mutations: usize,
    pub projected_interval_mutations: usize,
    pub terminal_handoffs_planned: usize,
    pub terminal_handoff_min_refill_bound: u32,
    pub terminal_handoff_max_refill_bound: u32,
}

#[cfg(test)]
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct StructuralRecurrenceResidentFootprint {
    pub completion_tables: usize,
    pub recurrence_states: usize,
    pub source_dependency_entries: usize,
    pub cursor_dependency_entries: usize,
    pub ready_slices: usize,
    pub sparse_retirement_nodes: usize,
    pub lifecycle_witnesses: usize,
    pub continuation_witnesses: usize,
}

#[cfg(test)]
thread_local! {
    static STRUCTURAL_RECURRENCE_FOOTPRINT:
        std::cell::Cell<StructuralRecurrenceFootprint> =
        const { std::cell::Cell::new(StructuralRecurrenceFootprint {
            sparse_set_clones: 0,
            full_sparse_validations: 0,
            interval_range_probes: 0,
            interval_candidates_examined: 0,
            resident_interval_mutations: 0,
            projected_interval_mutations: 0,
            terminal_handoffs_planned: 0,
            terminal_handoff_min_refill_bound: 0,
            terminal_handoff_max_refill_bound: 0,
        }) };
}

#[cfg(test)]
pub(crate) fn reset_structural_recurrence_footprint() {
    STRUCTURAL_RECURRENCE_FOOTPRINT.set(StructuralRecurrenceFootprint::default());
}

#[cfg(test)]
pub(crate) fn structural_recurrence_footprint() -> StructuralRecurrenceFootprint {
    STRUCTURAL_RECURRENCE_FOOTPRINT.get()
}

#[cfg(test)]
fn record_structural_recurrence_footprint(update: impl FnOnce(&mut StructuralRecurrenceFootprint)) {
    let mut footprint = STRUCTURAL_RECURRENCE_FOOTPRINT.get();
    update(&mut footprint);
    STRUCTURAL_RECURRENCE_FOOTPRINT.set(footprint);
}

fn encode_recurrence_schema(
    sink: &mut dyn CanonicalSignatureSink,
    schema: &[u8; 4],
) -> Result<(), EngineV2Error> {
    sink.write_bytes(schema)?;
    sink.write_u16(RECURRENCE_SCHEMA_VERSION)
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct StructuralCompletionLocus {
    key: StructuralRecurrenceKey,
    program_revision: u64,
    domain: StructuralDomain,
    descriptor_signature: Arc<[u8]>,
    source_signature: Arc<[u8]>,
    cursor_signature: Arc<[u8]>,
    band_signature: Arc<[u8]>,
    normalized_signature: Arc<[u8]>,
}

#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub(crate) struct StructuralRecurrenceKey {
    family: StructuralFamilyKey,
    cursor: CursorId,
    band_index: u32,
}

#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub(crate) struct StructuralSourceWitness {
    recurrence: StructuralRecurrenceKey,
    structural_ordinal: u64,
    descriptor_offset: u64,
    enqueued_at: Tick,
    binding_hint: Option<ResourceId>,
    completion_table_signature: Arc<[u8]>,
    completion_locus_signature: Arc<[u8]>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct StructuralSourceRangeWitness {
    recurrence: StructuralRecurrenceKey,
    structural_ordinal: u64,
    descriptor_offset: u64,
    len: u64,
    slices: Arc<[StructuralSourceRangeSlice]>,
    completion_table_signature: Arc<[u8]>,
    completion_locus_signature: Arc<[u8]>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct StructuralSourceRangeSlice {
    start: u64,
    end_exclusive: u64,
    timing: StructuralSourceTimeProjection,
    projection: StructuralReadyResourceProjection,
}

#[derive(Clone, Debug, Eq, PartialEq)]
enum StructuralSourceTimeProjection {
    Constant(Tick),
    Cycle {
        base: Arc<[Tick]>,
        period: DurationTick,
    },
}

#[derive(Clone, Debug, Eq, PartialEq)]
enum StructuralLifecyclePhase {
    Queued,
    Running {
        binding: StructuralBindingProvenance,
    },
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct StructuralOwnershipProvenance {
    key: OwnershipKey,
    owner_instance: InstanceId,
    allocations: Arc<[Allocation]>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct StructuralBindingProvenance {
    direct_allocations: Arc<[Allocation]>,
    ownership: Option<StructuralOwnershipProvenance>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct StructuralLifecycleWitness {
    instance: InstanceId,
    source: StructuralSourceWitness,
    enqueued_at: Tick,
    binding_formula_signature: Arc<[u8]>,
    phase: StructuralLifecyclePhase,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct StructuralContinuationWitness {
    instance: InstanceId,
    source: StructuralSourceWitness,
    outcome: ResolvedCompletionOutcome,
    refill_bound: u32,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct StructuralRecurrenceState {
    locus: StructuralCompletionLocus,
    exposed: u64,
    issued: u64,
    ready_slices: Arc<[StructuralReadySlice]>,
    last_issued_enqueued_at: Option<Tick>,
    retirements: SparseRetirementSet,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct StructuralReadySlice {
    start: u64,
    end_exclusive: u64,
    enqueued_at: Tick,
    projection: StructuralReadyResourceProjection,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum StructuralReadyResourceProjection {
    None,
    All(Arc<[ResourceId]>),
    Cycle {
        resources: Arc<[ResourceId]>,
        phase: u64,
        binds_instance: bool,
    },
    Periodic {
        pattern: Arc<[ResourceId]>,
        phase: u64,
        binds_instance: bool,
    },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct StructuralReadyProjectionRun {
    len: u64,
    projection: StructuralReadyResourceProjection,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct StructuralReadyExposure {
    len: u64,
    runs: Arc<[StructuralReadyProjectionRun]>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(crate) struct StructuralRecurrenceStore {
    completion_tables: BTreeMap<StructuralFamilyKey, CompletionLocusTable>,
    states: BTreeMap<StructuralRecurrenceKey, StructuralRecurrenceState>,
    state_counts: BTreeMap<StructuralFamilyKey, u64>,
    keys_by_source: BTreeMap<StructuralFamilyKey, BTreeSet<StructuralRecurrenceKey>>,
    keys_by_cursor: BTreeMap<CursorId, BTreeSet<StructuralRecurrenceKey>>,
    lifecycles: BTreeMap<InstanceId, StructuralLifecycleWitness>,
    continuations: BTreeMap<InstanceId, StructuralContinuationWitness>,
    witness_counts: BTreeMap<StructuralRecurrenceKey, u64>,
    continuation_witness_counts: BTreeMap<StructuralRecurrenceKey, u64>,
    lifecycle_counts: BTreeMap<StructuralFamilyKey, u64>,
    continuation_counts: BTreeMap<StructuralFamilyKey, u64>,
    source_dependency_entries: usize,
    cursor_dependency_entries: usize,
    ready_slice_entries: usize,
    sparse_retirement_nodes: usize,
}

struct StructuralLifecycleJournalProjection {
    endpoint: Option<StructuralLifecycleWitness>,
    terminal_running: Option<StructuralLifecycleWitness>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct StructuralRetirementPlan {
    pub(crate) recurrence_edits: Vec<StructuralRecurrenceEdit>,
    pub(crate) lifecycle_edit: StructuralLifecycleEdit,
    pub(crate) continuation_edit: Option<StructuralContinuationEdit>,
    pub(crate) completion_table_edit: Option<StructuralCompletionTableEdit>,
    pub(crate) terminal_source: Option<(StructuralFamilyKey, StructuralAuthoritySource)>,
    pub(crate) outcome: ResolvedCompletionOutcome,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(crate) struct StructuralFrontierPlan {
    pub(crate) exposure_edits: Vec<StructuralRecurrenceEdit>,
    pub(crate) issues: Vec<(StructuralRecurrenceEdit, StructuralSourceWitness)>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct SparseRetirementSet {
    len: u64,
    retired: u64,
    root: Option<Arc<RetirementNode>>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
enum RetirementNode {
    Full,
    Branch {
        retired: u64,
        resident_nodes: usize,
        left: Option<Arc<RetirementNode>>,
        right: Option<Arc<RetirementNode>>,
    },
}

#[cfg(test)]
#[path = "../../../tests/workload/structural/recurrence/unit.rs"]
mod tests;

pub(super) fn checked_tick_add_cycles(
    start: Tick,
    duration: DurationTick,
    cycles: u64,
) -> Result<Tick, EngineV2Error> {
    let delta = duration
        .raw()
        .checked_mul(i128::from(cycles))
        .ok_or(EngineV2Error::TickOverflow)?;
    Tick::new(
        start
            .raw()
            .checked_add(delta)
            .ok_or(EngineV2Error::TickOverflow)?,
    )
}
