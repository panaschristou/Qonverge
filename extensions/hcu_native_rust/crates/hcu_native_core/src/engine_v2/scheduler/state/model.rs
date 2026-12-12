use std::collections::BTreeMap;

use super::super::{Diagnostics, LaneId, PolicyState};
use super::{
    append_bytes, signature_len, AccountingLedger, Allocation, BatchCompletionAnchorStore,
    BatchCompletionDependencyStore, BatchCompletionIssuanceStore, BatchFormationKey,
    BatchFormationStore, BatchTraceDescriptor, BufferedTraceSink, CursorStore, DurationTick,
    EngineV2Error, EventFrontier, ExecutionScope, InstanceFrontierIndex, InstanceId, InstanceStore,
    JobId, LogicalOpId, OwnershipLookupIndex, OwnershipStore, OwnershipTemplate, PlanningAuthority,
    Program, ProgramReachabilityCache, QecStore, QueueIdentity, ReadyResourceIndex, ReadyStore,
    ResourceBindingKey, ResourceCatalog, ResourceId, RunningPublicQueueIndex, RunningStore,
    ScalarSequenceOccupancyIndex, SchedulerChoiceFrontier, SequenceId, StructuralFallbackStore,
    StructuralFamilyStore, StructuralRecurrenceStore, StructuralStickyBindingStore, TemplateId,
    Tick, TraceConfig,
};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ReadyEntry {
    pub instance: InstanceId,
    pub enqueued_at: Tick,
    pub queue_sequence: SequenceId,
    pub public_queue: Option<QueueIdentity>,
}

impl ReadyEntry {
    pub const fn new(instance: InstanceId, enqueued_at: Tick, queue_sequence: SequenceId) -> Self {
        Self {
            instance,
            enqueued_at,
            queue_sequence,
            public_queue: None,
        }
    }

    pub const fn with_public_queue(mut self, public_queue: QueueIdentity) -> Self {
        self.public_queue = Some(public_queue);
        self
    }

    pub(super) fn append_signature(&self, bytes: &mut Vec<u8>) {
        bytes.extend_from_slice(&self.instance.0.to_le_bytes());
        bytes.extend_from_slice(&self.enqueued_at.raw().to_le_bytes());
        bytes.extend_from_slice(&self.queue_sequence.0.to_le_bytes());
        match self.public_queue {
            Some(queue) => {
                bytes.push(1);
                queue.append_signature(bytes);
            }
            None => bytes.push(0),
        }
    }
}

#[derive(Debug, Eq, PartialEq)]
pub struct RunningEntry {
    pub instance: InstanceId,
    pub allocations: Vec<Allocation>,
    pub service_started_at: Option<Tick>,
    pub active_service_ticks: DurationTick,
    pub active_since: Option<Tick>,
    pub batch: Option<String>,
    pub batch_leader: bool,
    pub batch_resource: Option<ResourceId>,
    pub batch_formation: Option<BatchFormationKey>,
    pub public_queue: Option<QueueIdentity>,
    pub batch_trace: Option<BatchTraceDescriptor>,
}

impl Clone for RunningEntry {
    fn clone(&self) -> Self {
        Self {
            instance: self.instance,
            allocations: self.allocations.clone(),
            service_started_at: self.service_started_at,
            active_service_ticks: self.active_service_ticks,
            active_since: self.active_since,
            batch: self.batch.clone(),
            batch_leader: self.batch_leader,
            batch_resource: self.batch_resource,
            batch_formation: self.batch_formation,
            public_queue: self.public_queue,
            batch_trace: self.batch_trace.clone(),
        }
    }

    fn clone_from(&mut self, source: &Self) {
        self.instance = source.instance;
        self.allocations.clone_from(&source.allocations);
        self.service_started_at = source.service_started_at;
        self.active_service_ticks = source.active_service_ticks;
        self.active_since = source.active_since;
        self.batch.clone_from(&source.batch);
        self.batch_leader = source.batch_leader;
        self.batch_resource = source.batch_resource;
        self.batch_formation = source.batch_formation;
        self.public_queue = source.public_queue;
        self.batch_trace.clone_from(&source.batch_trace);
    }
}

impl RunningEntry {
    pub fn new(instance: InstanceId, allocations: Vec<Allocation>) -> Self {
        Self {
            instance,
            allocations,
            service_started_at: None,
            active_service_ticks: DurationTick::ZERO,
            active_since: None,
            batch: None,
            batch_leader: false,
            batch_resource: None,
            batch_formation: None,
            public_queue: None,
            batch_trace: None,
        }
    }

    pub(crate) fn pause_at(&mut self, now: Tick) -> Result<(), EngineV2Error> {
        let started = self
            .active_since
            .or(self.service_started_at)
            .or_else(|| {
                self.allocations
                    .iter()
                    .map(|allocation| allocation.started_at)
                    .min()
            })
            .ok_or_else(|| EngineV2Error::KernelInvariant {
                phase: "preemption",
                message: format!(
                    "running instance {} has no active service origin",
                    self.instance.0
                ),
            })?;
        let elapsed = now.checked_duration_since(started)?;
        self.active_service_ticks = self.active_service_ticks.checked_add(elapsed)?;
        self.active_since = None;
        Ok(())
    }

    pub(crate) fn resume_at(&mut self, now: Tick) -> Result<(), EngineV2Error> {
        if self.active_since.is_some() {
            return Err(EngineV2Error::KernelInvariant {
                phase: "resume",
                message: format!("instance {} is already active", self.instance.0),
            });
        }
        self.active_since = Some(now);
        Ok(())
    }

    pub(crate) fn active_service_duration_at(
        &self,
        now: Tick,
    ) -> Result<Option<DurationTick>, EngineV2Error> {
        let Some(active_since) = self.active_since else {
            return (self.active_service_ticks != DurationTick::ZERO)
                .then_some(self.active_service_ticks)
                .map_or(Ok(None), |duration| Ok(Some(duration)));
        };
        Ok(Some(
            self.active_service_ticks
                .checked_add(now.checked_duration_since(active_since)?)?,
        ))
    }

    pub(super) fn append_signature(&self, bytes: &mut Vec<u8>) {
        bytes.extend_from_slice(&self.instance.0.to_le_bytes());
        bytes.extend_from_slice(&signature_len(self.allocations.len()).to_le_bytes());
        for allocation in &self.allocations {
            allocation.append_signature(bytes);
        }
        match self.service_started_at {
            Some(started) => {
                bytes.push(1);
                bytes.extend_from_slice(&started.raw().to_le_bytes());
            }
            None => bytes.push(0),
        }
        bytes.extend_from_slice(&self.active_service_ticks.raw().to_le_bytes());
        match self.active_since {
            Some(started) => {
                bytes.push(1);
                bytes.extend_from_slice(&started.raw().to_le_bytes());
            }
            None => bytes.push(0),
        }
        match &self.batch {
            Some(batch) => {
                bytes.push(1);
                append_bytes(bytes, batch.as_bytes());
            }
            None => bytes.push(0),
        }
        bytes.push(u8::from(self.batch_leader));
        match self.batch_resource {
            Some(resource) => {
                bytes.push(1);
                bytes.extend_from_slice(&resource.0.to_le_bytes());
            }
            None => bytes.push(0),
        }
        match self.batch_formation {
            Some(key) => {
                bytes.push(1);
                bytes.extend_from_slice(&key.resource.0.to_le_bytes());
                bytes.extend_from_slice(&key.batch.0.to_le_bytes());
            }
            None => bytes.push(0),
        }
        match self.public_queue {
            Some(queue) => {
                bytes.push(1);
                queue.append_signature(bytes);
            }
            None => bytes.push(0),
        }
        match &self.batch_trace {
            Some(trace) => {
                bytes.push(1);
                trace.append_signature(bytes);
            }
            None => bytes.push(0),
        }
    }
}

#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct OwnershipKey {
    pub job: JobId,
    pub scope: ExecutionScope,
    pub device: ResourceId,
}

impl OwnershipKey {
    pub fn new(job: JobId, device: ResourceId) -> Self {
        Self {
            job,
            scope: ExecutionScope::root(),
            device,
        }
    }

    pub fn in_scope(job: JobId, scope: ExecutionScope, device: ResourceId) -> Self {
        Self { job, scope, device }
    }

    pub(crate) fn matches_identity(&self, identity: &LogicalOpId) -> bool {
        self.job == identity.job && self.scope == identity.scope
    }

    pub(crate) fn authorizes_service_identity(&self, identity: &LogicalOpId) -> bool {
        self.job == identity.job && self.scope.is_ancestor_of(&identity.scope)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OwnershipRecord {
    pub key: OwnershipKey,
    pub owner_instance: InstanceId,
    pub acquire_template: TemplateId,
    pub service_templates: Vec<TemplateId>,
    pub release_template: TemplateId,
    pub template: OwnershipTemplate,
    pub allocations: Vec<Allocation>,
    pub public_lane: LaneId,
    pub service_queues: BTreeMap<TemplateId, QueueIdentity>,
}

impl OwnershipRecord {
    pub(super) fn append_signature(&self, bytes: &mut Vec<u8>) {
        bytes.extend_from_slice(&self.key.job.0.to_le_bytes());
        self.key.scope.append_signature(bytes);
        bytes.extend_from_slice(&self.key.device.0.to_le_bytes());
        bytes.extend_from_slice(&self.owner_instance.0.to_le_bytes());
        bytes.extend_from_slice(&self.acquire_template.0.to_le_bytes());
        bytes.extend_from_slice(&signature_len(self.service_templates.len()).to_le_bytes());
        for service in &self.service_templates {
            bytes.extend_from_slice(&service.0.to_le_bytes());
        }
        bytes.extend_from_slice(&self.release_template.0.to_le_bytes());
        self.template.append_signature(bytes);
        bytes.extend_from_slice(&self.public_lane.0.to_le_bytes());
        bytes.extend_from_slice(&signature_len(self.allocations.len()).to_le_bytes());
        for allocation in &self.allocations {
            allocation.append_signature(bytes);
        }
        bytes.extend_from_slice(&signature_len(self.service_queues.len()).to_le_bytes());
        for (template, queue) in &self.service_queues {
            bytes.extend_from_slice(&template.0.to_le_bytes());
            queue.append_signature(bytes);
        }
    }
}

#[derive(Debug)]
pub struct SchedulerState {
    pub now: Tick,
    pub(crate) next_instance: InstanceId,
    pub next_sequence: SequenceId,
    pub next_queue_sequence: SequenceId,
    pub topology_epoch: u64,
    pub random_seed_authority: u64,
    pub(crate) events: EventFrontier,
    pub program: Program,
    pub qec: QecStore,
    pub(crate) validated_program_revision: Option<u64>,
    /// Derived validation cache; excluded from scheduler signatures.
    pub(crate) validated_program_reachability: Option<ProgramReachabilityCache>,
    pub(crate) planning_authority: PlanningAuthority,
    pub(crate) cursors: CursorStore,
    pub(crate) instances: InstanceStore,
    pub(crate) structural_families: StructuralFamilyStore,
    pub(crate) structural_fallbacks: StructuralFallbackStore,
    pub(crate) structural_recurrence: StructuralRecurrenceStore,
    pub(crate) instance_frontiers: InstanceFrontierIndex,
    pub(crate) scheduler_choice_frontier: SchedulerChoiceFrontier,
    pub(crate) ready: ReadyStore,
    pub(crate) ready_resources: ReadyResourceIndex,
    pub(crate) running: RunningStore,
    pub(crate) running_public_queues: RunningPublicQueueIndex,
    pub(crate) ownerships: OwnershipStore,
    pub(crate) ownership_lookup: OwnershipLookupIndex,
    pub(crate) scalar_sequence_occupancy: ScalarSequenceOccupancyIndex,
    pub(crate) batch_formations: BatchFormationStore,
    pub(crate) batch_completion_anchors: BatchCompletionAnchorStore,
    pub(crate) batch_completion_issuances: BatchCompletionIssuanceStore,
    pub(crate) batch_completion_dependencies: BatchCompletionDependencyStore,
    /// Reconstructible test-only B2 shadow state. It is excluded from all
    /// signatures, accounting, trace, and public views.
    #[cfg(test)]
    pub(crate) dense_indexes: crate::engine_v2::scheduler::executor::DenseSchedulerIndexes,
    /// Rich-value mirror addressed by `dense_indexes`; likewise derived and
    /// excluded from every semantic authority surface.
    #[cfg(test)]
    pub(crate) dense_columns: crate::engine_v2::scheduler::executor::DenseSchedulerColumns,
    /// B5 mutation-local certificates for the derived dense mirror. Proofs are
    /// excluded from signatures, and semantic equality.
    #[cfg(test)]
    pub(crate) dense_invariant_proofs:
        crate::engine_v2::scheduler::executor::DenseInvariantProofLedger,
    /// Reusable B4 opcode/scratch owner. Like the B2 sidecar, it is derived,
    /// test-only during shadow qualification, and outside semantic authority.
    #[cfg(test)]
    pub(crate) kernel_executor: crate::engine_v2::scheduler::executor::KernelExecutor,
    pub(crate) resource_bindings: BTreeMap<ResourceBindingKey, ResourceId>,
    pub(crate) structural_sticky_bindings: StructuralStickyBindingStore,
    pub(crate) instance_bindings: BTreeMap<InstanceId, ResourceId>,
    pub(crate) running_allocation_count: usize,
    pub(crate) ownership_allocation_count: usize,
    pub resources: ResourceCatalog,
    pub policy: PolicyState,
    pub diagnostics: Diagnostics,
    pub accounting: AccountingLedger,
    pub trace: BufferedTraceSink,
}

impl Default for SchedulerState {
    fn default() -> Self {
        Self {
            now: Tick::ZERO,
            next_instance: InstanceId(1),
            next_sequence: SequenceId(0),
            next_queue_sequence: SequenceId(1),
            topology_epoch: 0,
            random_seed_authority: 0,
            events: EventFrontier::default(),
            program: Program::default(),
            qec: QecStore::default(),
            validated_program_revision: None,
            validated_program_reachability: None,
            planning_authority: PlanningAuthority::default(),
            cursors: CursorStore::default(),
            instances: InstanceStore::default(),
            structural_families: StructuralFamilyStore::default(),
            structural_fallbacks: StructuralFallbackStore::default(),
            structural_recurrence: StructuralRecurrenceStore::default(),
            instance_frontiers: InstanceFrontierIndex::default(),
            scheduler_choice_frontier: SchedulerChoiceFrontier::default(),
            ready: ReadyStore::default(),
            ready_resources: ReadyResourceIndex::default(),
            running: RunningStore::default(),
            running_public_queues: RunningPublicQueueIndex::default(),
            ownerships: OwnershipStore::default(),
            ownership_lookup: OwnershipLookupIndex::default(),
            scalar_sequence_occupancy: ScalarSequenceOccupancyIndex::default(),
            batch_formations: BatchFormationStore::default(),
            batch_completion_anchors: BatchCompletionAnchorStore::default(),
            batch_completion_issuances: BatchCompletionIssuanceStore::default(),
            batch_completion_dependencies: BatchCompletionDependencyStore::default(),
            #[cfg(test)]
            dense_indexes: crate::engine_v2::scheduler::executor::DenseSchedulerIndexes::default(),
            #[cfg(test)]
            dense_columns: crate::engine_v2::scheduler::executor::DenseSchedulerColumns::default(),
            #[cfg(test)]
            dense_invariant_proofs:
                crate::engine_v2::scheduler::executor::DenseInvariantProofLedger::default(),
            #[cfg(test)]
            kernel_executor: crate::engine_v2::scheduler::executor::KernelExecutor::default(),
            resource_bindings: BTreeMap::new(),
            structural_sticky_bindings: StructuralStickyBindingStore::default(),
            instance_bindings: BTreeMap::new(),
            running_allocation_count: 0,
            ownership_allocation_count: 0,
            resources: ResourceCatalog::default(),
            policy: PolicyState::default(),
            diagnostics: Diagnostics::default(),
            accounting: AccountingLedger::default(),
            trace: BufferedTraceSink::new(TraceConfig::default()),
        }
    }
}
