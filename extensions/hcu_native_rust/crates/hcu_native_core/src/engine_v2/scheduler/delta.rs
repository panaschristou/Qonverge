use std::collections::{BTreeMap, BTreeSet};

use smallvec::SmallVec;

pub use crate::engine_v2::ir::structural::StructuralFallbackReason;

use super::{
    AccountingDelta, Allocation, BatchCompletionAnchor, BatchCompletionDependency,
    BatchCompletionDependencyKey, BatchCompletionIssuance, BatchFormationEvidence,
    BatchFormationKey, BatchFormationProvenance, BatchFormationReason, CursorId, CursorState,
    DurationTick, EventPayload, EventPhase, ExecutionScope, InstanceId, InstanceStatus, JobId,
    OwnershipKey, OwnershipRecord, PublicQueueOrigin, QecBufferTokenEdit, QecPhase, QecProcessEdit,
    QecTransitionKind, ReadyEntry, ResourceBundleOperation, ResourceId, RunningEntry,
    RuntimeInstance, ScheduledEvent, SequenceId, SequenceRange, StructuralCompletionTableEdit,
    StructuralContinuationEdit, StructuralFallbackEdit, StructuralFamilyEdit, StructuralFamilyKey,
    StructuralLifecycleEdit, StructuralRecurrenceEdit, StructuralStickyBindingEdit, Tick,
};

mod lifecycle;
mod merge;
mod sequence;
mod store;
mod structural;

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct ResourceBindingKey {
    pub job: JobId,
    pub scope: ExecutionScope,
    pub base: String,
}

impl ResourceBindingKey {
    pub fn new(job: JobId, base: impl Into<String>) -> Self {
        Self {
            job,
            scope: ExecutionScope::root(),
            base: base.into(),
        }
    }

    pub fn in_scope(job: JobId, scope: ExecutionScope, base: impl Into<String>) -> Self {
        Self {
            job,
            scope,
            base: base.into(),
        }
    }

    pub fn matches_identity(&self, identity: &super::LogicalOpId) -> bool {
        self.job == identity.job && self.scope == identity.scope
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ResourceBindingEdit {
    pub key: ResourceBindingKey,
    pub before: Option<ResourceId>,
    pub after: Option<ResourceId>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct InstanceBindingEdit {
    pub instance: InstanceId,
    pub before: Option<ResourceId>,
    pub after: Option<ResourceId>,
}

#[derive(Clone, Debug, Default, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum BoundaryReason {
    #[default]
    Unspecified,
    Event(EventPhase),
    ExternalArrival,
    ResourceInternal,
    PolicyDecision,
    Materialization,
    TopologyChange,
    RandomDraw,
    RateChange,
    StructuralFallback(StructuralFallbackReason),
}

impl BoundaryReason {
    pub(crate) fn append_signature(&self, bytes: &mut Vec<u8>) {
        match self {
            Self::Unspecified => bytes.push(0),
            Self::Event(phase) => {
                bytes.push(1);
                bytes.push(*phase as u8);
            }
            Self::ExternalArrival => bytes.push(2),
            Self::ResourceInternal => bytes.push(3),
            Self::PolicyDecision => bytes.push(4),
            Self::Materialization => bytes.push(5),
            Self::TopologyChange => bytes.push(6),
            Self::RandomDraw => bytes.push(7),
            Self::RateChange => bytes.push(8),
            Self::StructuralFallback(reason) => {
                bytes.push(9);
                reason.append_signature(bytes);
            }
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct ResourceBindingGuard {
    pub(crate) key: ResourceBindingKey,
    pub(crate) expected: Option<ResourceId>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct OwnershipGuard {
    pub(crate) key: OwnershipKey,
    pub(crate) expected: Option<OwnershipRecord>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct AdmissionGuard {
    pub(crate) instance_binding: Option<ResourceId>,
    pub(crate) sticky_binding: Option<ResourceBindingGuard>,
    pub(crate) ownership: Option<OwnershipGuard>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StartedAllocation {
    pub instance: InstanceId,
    pub operation_index: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CompletedAllocation {
    pub instance: InstanceId,
    pub operation_index: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ValueChange<T> {
    pub before: T,
    pub after: T,
}

impl<T> ValueChange<T> {
    pub const fn new(before: T, after: T) -> Self {
        Self { before, after }
    }
}

#[doc(hidden)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SchedulerChoiceAuthorityEdit {
    before: u128,
    after: u128,
}

impl Default for SchedulerChoiceAuthorityEdit {
    fn default() -> Self {
        Self {
            before: 0,
            after: 1,
        }
    }
}

impl SchedulerChoiceAuthorityEdit {
    fn steps(self) -> Result<u128, super::EngineV2Error> {
        let steps = self.after.checked_sub(self.before).ok_or_else(|| {
            delta_invariant("scheduler-choice authority edit has reversed endpoints")
        })?;
        if steps == 0 {
            return Err(delta_invariant(
                "scheduler-choice authority edit must advance the frontier",
            ));
        }
        Ok(steps)
    }

    fn preflight_merge(self, other: Self) -> Result<(), super::EngineV2Error> {
        let incoming_steps = other.steps()?;
        self.steps()?;
        self.after
            .checked_add(incoming_steps)
            .ok_or(super::EngineV2Error::IdentityOverflow(
                "scheduler-choice authority generation",
            ))?;
        Ok(())
    }

    fn merge_preflighted(&mut self, other: Self) {
        self.after = self
            .after
            .checked_add(
                other
                    .steps()
                    .expect("scheduler-choice authority merge was preflighted"),
            )
            .expect("scheduler-choice authority merge was preflighted");
    }

    pub(in crate::engine_v2::scheduler) fn checked_merged(
        self,
        other: Self,
    ) -> Result<Self, super::EngineV2Error> {
        self.preflight_merge(other)?;
        let mut merged = self;
        merged.merge_preflighted(other);
        Ok(merged)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct InstanceEdit {
    pub instance: InstanceId,
    pub before: Option<RuntimeInstance>,
    pub after: Option<RuntimeInstance>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ReadyEdit {
    pub instance: InstanceId,
    pub before: Option<ReadyEntry>,
    pub after: Option<ReadyEntry>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RunningEdit {
    pub instance: InstanceId,
    pub before: Option<RunningEntry>,
    pub after: Option<RunningEntry>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CursorEdit {
    pub cursor: CursorId,
    pub before: Option<CursorState>,
    pub after: Option<CursorState>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OwnershipEdit {
    pub key: OwnershipKey,
    pub before: Option<OwnershipRecord>,
    pub after: Option<OwnershipRecord>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BatchFormationEdit {
    pub key: BatchFormationKey,
    pub before: Option<BatchFormationProvenance>,
    pub after: Option<BatchFormationProvenance>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BatchCompletionAnchorEdit {
    pub key: BatchFormationKey,
    pub before: Option<BatchCompletionAnchor>,
    pub after: Option<BatchCompletionAnchor>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BatchCompletionIssuanceEdit {
    pub key: BatchFormationKey,
    pub before: Option<BatchCompletionIssuance>,
    pub after: Option<BatchCompletionIssuance>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BatchCompletionDependencyEdit {
    pub key: BatchCompletionDependencyKey,
    pub before: Option<BatchCompletionDependency>,
    pub after: Option<BatchCompletionDependency>,
}

#[doc(hidden)]
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CanonicalLifecycleSpan {
    boundary: BoundaryReason,
    sequence: Option<ValueChange<SequenceId>>,
    queue_sequence: Option<ValueChange<SequenceId>>,
    scheduled: (usize, usize),
    compact_event_sequences: (usize, usize),
    resource_operations: (usize, usize),
    started: (usize, usize),
    completed: (usize, usize),
    instances: (usize, usize),
    ready: (usize, usize),
    running: (usize, usize),
    structural_families: (usize, usize),
    structural_fallbacks: (usize, usize),
    structural_recurrences: (usize, usize),
    structural_lifecycles: (usize, usize),
    ownerships: (usize, usize),
    qec_processes: (usize, usize),
    qec_buffer_tokens: (usize, usize),
}

impl CanonicalLifecycleSpan {
    pub(crate) const fn resource_operation_span(&self) -> (usize, usize) {
        self.resource_operations
    }

    pub(crate) const fn started_span(&self) -> (usize, usize) {
        self.started
    }

    pub(crate) const fn completed_span(&self) -> (usize, usize) {
        self.completed
    }

    pub(crate) const fn instance_span(&self) -> (usize, usize) {
        self.instances
    }

    pub(crate) const fn running_span(&self) -> (usize, usize) {
        self.running
    }

    pub(crate) const fn structural_recurrence_span(&self) -> (usize, usize) {
        self.structural_recurrences
    }

    pub(crate) const fn structural_lifecycle_span(&self) -> (usize, usize) {
        self.structural_lifecycles
    }

    pub(crate) const fn ownership_span(&self) -> (usize, usize) {
        self.ownerships
    }

    pub(crate) const fn qec_process_span(&self) -> (usize, usize) {
        self.qec_processes
    }

    pub(crate) const fn qec_buffer_token_span(&self) -> (usize, usize) {
        self.qec_buffer_tokens
    }

    fn full(delta: &TransitionDelta) -> Self {
        Self {
            boundary: delta.boundary.clone(),
            sequence: delta.sequence.clone(),
            queue_sequence: delta.queue_sequence.clone(),
            scheduled: (0, delta.scheduled.len()),
            compact_event_sequences: (0, delta.compact_event_sequences.len()),
            resource_operations: (0, delta.resource_operations.len()),
            started: (0, delta.started.len()),
            completed: (0, delta.completed.len()),
            instances: (0, delta.instances.len()),
            ready: (0, delta.ready.len()),
            running: (0, delta.running.len()),
            structural_families: (0, delta.structural_families.len()),
            structural_fallbacks: (0, delta.structural_fallbacks.len()),
            structural_recurrences: (0, delta.structural_recurrences.len()),
            structural_lifecycles: (0, delta.structural_lifecycles.len()),
            ownerships: (0, delta.ownerships.len()),
            qec_processes: (0, delta.qec_processes.len()),
            qec_buffer_tokens: (0, delta.qec_buffer_tokens.len()),
        }
    }

    fn offset_by(&mut self, delta: &TransitionDelta) {
        offset_span(&mut self.scheduled, delta.scheduled.len());
        offset_span(
            &mut self.compact_event_sequences,
            delta.compact_event_sequences.len(),
        );
        offset_span(
            &mut self.resource_operations,
            delta.resource_operations.len(),
        );
        offset_span(&mut self.started, delta.started.len());
        offset_span(&mut self.completed, delta.completed.len());
        offset_span(&mut self.instances, delta.instances.len());
        offset_span(&mut self.ready, delta.ready.len());
        offset_span(&mut self.running, delta.running.len());
        offset_span(
            &mut self.structural_families,
            delta.structural_families.len(),
        );
        offset_span(
            &mut self.structural_fallbacks,
            delta.structural_fallbacks.len(),
        );
        offset_span(
            &mut self.structural_recurrences,
            delta.structural_recurrences.len(),
        );
        offset_span(
            &mut self.structural_lifecycles,
            delta.structural_lifecycles.len(),
        );
        offset_span(&mut self.ownerships, delta.ownerships.len());
        offset_span(&mut self.qec_processes, delta.qec_processes.len());
        offset_span(&mut self.qec_buffer_tokens, delta.qec_buffer_tokens.len());
    }
}

fn offset_span(span: &mut (usize, usize), offset: usize) {
    span.0 = span
        .0
        .checked_add(offset)
        .expect("preflight_merge bounded lifecycle span offsets");
    span.1 = span
        .1
        .checked_add(offset)
        .expect("preflight_merge bounded lifecycle span offsets");
}

fn validate_lifecycle_span_partition(
    spans: &[CanonicalLifecycleSpan],
    select: impl Fn(&CanonicalLifecycleSpan) -> (usize, usize),
    length: usize,
    label: &str,
) -> Result<(), super::EngineV2Error> {
    let mut next = 0_usize;
    for span in spans {
        let (start, end) = select(span);
        if start != next || end < start || end > length {
            return Err(delta_invariant(format!(
                "canonical lifecycle span has noncontiguous {label}"
            )));
        }
        next = end;
    }
    if next != length {
        return Err(delta_invariant(format!(
            "canonical lifecycle spans do not cover all {label}"
        )));
    }
    Ok(())
}

fn validate_lifecycle_span_change_chain(
    spans: &[CanonicalLifecycleSpan],
    select: impl Fn(&CanonicalLifecycleSpan) -> &Option<ValueChange<SequenceId>>,
    aggregate: &Option<ValueChange<SequenceId>>,
    label: &'static str,
) -> Result<(), super::EngineV2Error> {
    let mut reconstructed = None;
    for change in spans.iter().filter_map(|span| select(span).clone()) {
        let incoming = Some(change);
        preflight_merge_change(&reconstructed, &incoming, label)?;
        merge_change_preflighted(&mut reconstructed, incoming);
    }
    if &reconstructed != aggregate {
        return Err(delta_invariant(format!(
            "canonical lifecycle spans diverge from aggregate {label}"
        )));
    }
    Ok(())
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct TransitionDelta {
    pub boundary: BoundaryReason,
    pub diagnostic_boundaries: Vec<BoundaryReason>,
    #[doc(hidden)]
    pub canonical_lifecycle_spans: Vec<CanonicalLifecycleSpan>,
    #[doc(hidden)]
    pub scheduler_choice_authority: SchedulerChoiceAuthorityEdit,
    #[doc(hidden)]
    pub time: Option<ValueChange<Tick>>,
    #[doc(hidden)]
    pub instance_frontier: Option<ValueChange<InstanceId>>,
    pub sequence: Option<ValueChange<SequenceId>>,
    pub queue_sequence: Option<ValueChange<SequenceId>>,
    pub topology_epoch: Option<ValueChange<u64>>,
    pub scheduled: Vec<ScheduledEvent>,
    pub consumed: Vec<ScheduledEvent>,
    #[doc(hidden)]
    pub compact_event_sequences: Vec<SequenceRange>,
    pub resource_operations: Vec<ResourceBundleOperation>,
    pub started: Vec<StartedAllocation>,
    pub completed: Vec<CompletedAllocation>,
    pub instances: Vec<InstanceEdit>,
    pub ready: Vec<ReadyEdit>,
    pub running: Vec<RunningEdit>,
    pub cursors: Vec<CursorEdit>,
    pub structural_families: Vec<StructuralFamilyEdit>,
    pub structural_fallbacks: Vec<StructuralFallbackEdit>,
    pub structural_completion_tables: Vec<StructuralCompletionTableEdit>,
    pub structural_recurrences: Vec<StructuralRecurrenceEdit>,
    pub structural_lifecycles: Vec<StructuralLifecycleEdit>,
    pub structural_continuations: Vec<StructuralContinuationEdit>,
    pub structural_sticky_bindings: Vec<StructuralStickyBindingEdit>,
    pub ownerships: Vec<OwnershipEdit>,
    pub batch_formations: Vec<BatchFormationEdit>,
    pub batch_completion_anchors: Vec<BatchCompletionAnchorEdit>,
    pub batch_completion_issuances: Vec<BatchCompletionIssuanceEdit>,
    pub batch_completion_dependencies: Vec<BatchCompletionDependencyEdit>,
    pub resource_bindings: Vec<ResourceBindingEdit>,
    pub instance_bindings: Vec<InstanceBindingEdit>,
    pub qec_processes: Vec<QecProcessEdit>,
    pub qec_buffer_tokens: Vec<QecBufferTokenEdit>,
    pub accounting: AccountingDelta,
}

impl TransitionDelta {
    pub(in crate::engine_v2::scheduler) fn reset_reusing_storage(&mut self) {
        let Self {
            boundary,
            diagnostic_boundaries,
            canonical_lifecycle_spans,
            scheduler_choice_authority,
            time,
            instance_frontier,
            sequence,
            queue_sequence,
            topology_epoch,
            scheduled,
            consumed,
            compact_event_sequences,
            resource_operations,
            started,
            completed,
            instances,
            ready,
            running,
            cursors,
            structural_families,
            structural_fallbacks,
            structural_completion_tables,
            structural_recurrences,
            structural_lifecycles,
            structural_continuations,
            structural_sticky_bindings,
            ownerships,
            batch_formations,
            batch_completion_anchors,
            batch_completion_issuances,
            batch_completion_dependencies,
            resource_bindings,
            instance_bindings,
            qec_processes,
            qec_buffer_tokens,
            accounting,
        } = self;
        *boundary = BoundaryReason::Unspecified;
        diagnostic_boundaries.clear();
        canonical_lifecycle_spans.clear();
        *scheduler_choice_authority = SchedulerChoiceAuthorityEdit::default();
        *time = None;
        *instance_frontier = None;
        *sequence = None;
        *queue_sequence = None;
        *topology_epoch = None;
        scheduled.clear();
        consumed.clear();
        compact_event_sequences.clear();
        resource_operations.clear();
        started.clear();
        completed.clear();
        instances.clear();
        ready.clear();
        running.clear();
        cursors.clear();
        structural_families.clear();
        structural_fallbacks.clear();
        structural_completion_tables.clear();
        structural_recurrences.clear();
        structural_lifecycles.clear();
        structural_continuations.clear();
        structural_sticky_bindings.clear();
        ownerships.clear();
        batch_formations.clear();
        batch_completion_anchors.clear();
        batch_completion_issuances.clear();
        batch_completion_dependencies.clear();
        resource_bindings.clear();
        instance_bindings.clear();
        qec_processes.clear();
        qec_buffer_tokens.clear();
        accounting.reset_reusing_storage();
    }
}

fn journaled_compact_ranges(
    ranges: impl IntoIterator<Item = SequenceRange>,
    change: &Option<ValueChange<SequenceId>>,
) -> Vec<SequenceRange> {
    let Some(change) = change else {
        return Vec::new();
    };
    ranges
        .into_iter()
        .filter(|range| range.first() < change.after && range.end_exclusive() > change.before)
        .collect()
}

fn validate_issued_sequence_intervals(
    issued: &BTreeSet<SequenceId>,
    compact: &[SequenceRange],
    change: &Option<ValueChange<SequenceId>>,
    name: &'static str,
) -> Result<(), super::EngineV2Error> {
    let Some(change) = change else {
        if issued.is_empty() && compact.is_empty() {
            return Ok(());
        }
        return Err(delta_invariant(format!(
            "{name} issuance requires an explicit journal"
        )));
    };
    if change.after < change.before {
        return Err(delta_invariant(format!("{name} change regresses")));
    }

    let mut intervals = Vec::with_capacity(issued.len().saturating_add(compact.len()));
    for sequence in issued {
        let end = sequence
            .0
            .checked_add(1)
            .map(SequenceId)
            .ok_or(super::EngineV2Error::IdentityOverflow("sequence journal"))?;
        intervals.push((*sequence, end));
    }
    intervals.extend(
        compact
            .iter()
            .map(|range| (range.first(), range.end_exclusive())),
    );
    intervals.sort_unstable();

    let mut frontier = change.before;
    for (start, end) in intervals {
        if start != frontier || end <= start {
            return Err(delta_invariant(format!(
                "{name} journal does not issue every reserved identity exactly once"
            )));
        }
        frontier = end;
    }
    if frontier != change.after {
        return Err(delta_invariant(format!(
            "{name} journal does not issue every reserved identity exactly once"
        )));
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum LifecycleTransition {
    Admission,
    Completion,
    Cancellation,
}

const INLINE_VALIDATION_ENDPOINTS: usize = 8;

struct ValidationEndpointMap<K, V> {
    inline: SmallVec<[(K, V); INLINE_VALIDATION_ENDPOINTS]>,
    spilled: Option<BTreeMap<K, V>>,
    #[cfg(test)]
    legacy: Option<BTreeMap<K, V>>,
}

impl<K: Ord, V> ValidationEndpointMap<K, V> {
    fn new() -> Self {
        Self {
            inline: SmallVec::new(),
            spilled: None,
            #[cfg(test)]
            legacy: legacy_validation_endpoint_map_for_test().then(BTreeMap::new),
        }
    }

    fn insert(&mut self, key: K, value: V) -> Option<V> {
        #[cfg(test)]
        if let Some(legacy) = &mut self.legacy {
            return legacy.insert(key, value);
        }
        if let Some(spilled) = &mut self.spilled {
            return spilled.insert(key, value);
        }
        if let Some((_, endpoint)) = self
            .inline
            .iter_mut()
            .find(|(existing, _)| existing == &key)
        {
            return Some(std::mem::replace(endpoint, value));
        }
        if self.inline.len() < INLINE_VALIDATION_ENDPOINTS {
            self.inline.push((key, value));
            return None;
        }

        let mut spilled = BTreeMap::new();
        spilled.extend(self.inline.drain(..));
        let previous = spilled.insert(key, value);
        self.spilled = Some(spilled);
        previous
    }
}

#[cfg(test)]
fn legacy_validation_endpoint_map_for_test() -> bool {
    use std::sync::OnceLock;

    static LEGACY: OnceLock<bool> = OnceLock::new();
    *LEGACY.get_or_init(|| {
        std::env::var_os("HYBRIDQC_TEST_LEGACY_VALIDATION_ENDPOINTS")
            .is_some_and(|value| value == "1")
    })
}

fn validate_edit_chain<'a, K: Ord, T: Eq + 'a>(
    name: &'static str,
    edits: impl IntoIterator<Item = (K, &'a Option<T>, &'a Option<T>)>,
) -> Result<(), super::EngineV2Error> {
    let mut endpoints = ValidationEndpointMap::new();
    for (key, before, after) in edits {
        if endpoints
            .insert(key, after)
            .is_some_and(|previous| previous != before)
        {
            return Err(delta_invariant(format!("noncontiguous {name} edit chain")));
        }
    }
    Ok(())
}

fn validate_binding_chain<'a>(
    edits: impl IntoIterator<Item = &'a ResourceBindingEdit>,
) -> Result<(), super::EngineV2Error> {
    let mut endpoints = ValidationEndpointMap::new();
    for edit in edits {
        if edit.before.is_some() || edit.after.is_none() {
            return Err(delta_invariant(
                "sticky resource bindings are append-only for the job lifetime",
            ));
        }
        if endpoints
            .insert(&edit.key, &edit.after)
            .is_some_and(|previous| previous != &edit.before)
        {
            return Err(delta_invariant(
                "noncontiguous resource binding edit chain".to_string(),
            ));
        }
    }
    Ok(())
}

fn delta_invariant(message: impl Into<String>) -> super::EngineV2Error {
    super::EngineV2Error::KernelInvariant {
        phase: "transition-delta",
        message: message.into(),
    }
}

fn preflight_merge_change<T: Eq>(
    target: &Option<ValueChange<T>>,
    incoming: &Option<ValueChange<T>>,
    name: &'static str,
) -> Result<(), super::EngineV2Error> {
    if let (Some(existing), Some(change)) = (target, incoming) {
        if existing.after != change.before {
            return Err(super::EngineV2Error::KernelInvariant {
                phase: "transition-delta",
                message: format!("non-contiguous {name} changes cannot be merged"),
            });
        }
    }
    Ok(())
}

fn merge_change_preflighted<T>(
    target: &mut Option<ValueChange<T>>,
    incoming: Option<ValueChange<T>>,
) {
    match (target.as_mut(), incoming) {
        (_, None) => {}
        (None, Some(change)) => *target = Some(change),
        (Some(existing), Some(change)) => existing.after = change.after,
    }
}

#[cfg(test)]
#[path = "../tests/scheduler/delta.rs"]
mod tests;
