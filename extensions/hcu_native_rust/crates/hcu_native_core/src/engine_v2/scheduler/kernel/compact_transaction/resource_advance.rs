use super::{
    prepared_kernel_transaction_invariant, BoundaryReason, DurationTick, EngineV2Error, InstanceId,
    OwnershipEdit, PreparedAdmissionReceipt, PreparedAdmissionResource, PreparedQecProcessEdit,
    PreparedResourceAdvance, ReadyEntry, ReclaimableBufferPrefix, ResourceId, ResourceTransaction,
    RunningEntry, RuntimeInstance, ScheduledEvent, SequenceId, Tick, TransitionDelta, ValueChange,
};

pub(in crate::engine_v2::scheduler) struct CompactResourceAdvanceTransaction {
    pub(in crate::engine_v2::scheduler) prepared: PreparedResourceAdvance,
    pub(in crate::engine_v2::scheduler) time: ValueChange<Tick>,
    pub(in crate::engine_v2::scheduler) elapsed: DurationTick,
}

/// Exact inverse/public-view authority retained after a compact resource
/// advance commits.
pub(in crate::engine_v2::scheduler) struct AppliedCompactResourceAdvance {
    pub(in crate::engine_v2::scheduler) operation: ResourceTransaction,
    pub(in crate::engine_v2::scheduler) time: ValueChange<Tick>,
    pub(in crate::engine_v2::scheduler) elapsed: DurationTick,
    pub(in crate::engine_v2::scheduler) active_resources: Vec<ResourceId>,
}

/// Authoritative B1/B4 operands for one ordinary scalar service admission.
///
/// The resource operation is already the canonical resource journal produced
/// by the general arbiter. The remaining operands are compact endpoints and
/// proof authority; no `TransitionDelta` is constructed on the production
/// segmented path.
pub(in crate::engine_v2::scheduler) struct CompactScalarAdmissionTransaction {
    pub(in crate::engine_v2::scheduler) receipt: PreparedAdmissionReceipt,
    pub(in crate::engine_v2::scheduler) resource: PreparedAdmissionResource,
    pub(in crate::engine_v2::scheduler) instance: InstanceId,
    pub(in crate::engine_v2::scheduler) ready: ReadyEntry,
    pub(in crate::engine_v2::scheduler) running: RunningEntry,
    pub(in crate::engine_v2::scheduler) scheduled: Option<ScheduledEvent>,
    pub(in crate::engine_v2::scheduler) sequence: Option<ValueChange<SequenceId>>,
    pub(in crate::engine_v2::scheduler) qec_process: Option<PreparedQecProcessEdit>,
    pub(in crate::engine_v2::scheduler) qec_buffer_prefix: Option<ReclaimableBufferPrefix>,
    pub(in crate::engine_v2::scheduler) ownership: Option<OwnershipEdit>,
    pub(in crate::engine_v2::scheduler) retain_materialization_endpoints: bool,
}

pub(in crate::engine_v2::scheduler) enum CompactAdmissionMaterialization {
    Resident,
    Owned {
        before: RuntimeInstance,
        running: RunningEntry,
    },
}

impl CompactResourceAdvanceTransaction {
    pub(in crate::engine_v2::scheduler) fn new(
        prepared: PreparedResourceAdvance,
        time: ValueChange<Tick>,
        elapsed: DurationTick,
    ) -> Result<Self, EngineV2Error> {
        if prepared.operation().advance_frontier() != Some((time.before, time.after))
            || time.after.checked_duration_since(time.before)? != elapsed
            || (elapsed == DurationTick::ZERO && !prepared.active_resources().is_empty())
            || prepared
                .active_resources()
                .windows(2)
                .any(|pair| pair[0] >= pair[1])
        {
            return Err(prepared_kernel_transaction_invariant(
                "compact resource advance operands are noncanonical",
            ));
        }
        Ok(Self {
            prepared,
            time,
            elapsed,
        })
    }

    pub(in crate::engine_v2::scheduler) fn operation(&self) -> &ResourceTransaction {
        self.prepared.operation()
    }

    pub(in crate::engine_v2::scheduler) fn active_resources(&self) -> &[ResourceId] {
        self.prepared.active_resources()
    }

    #[cfg(test)]
    pub(in crate::engine_v2::scheduler) fn materialize_planned_delta(&self) -> TransitionDelta {
        AppliedCompactResourceAdvance {
            operation: self.prepared.operation().clone(),
            time: self.time.clone(),
            elapsed: self.elapsed,
            active_resources: self.prepared.active_resources().to_vec(),
        }
        .materialize_delta()
    }
}

impl AppliedCompactResourceAdvance {
    pub(in crate::engine_v2::scheduler) fn materialize_delta(&self) -> TransitionDelta {
        let active_resource_wall = if self.active_resources.is_empty() {
            Default::default()
        } else {
            std::collections::BTreeMap::from([(self.active_resources.clone(), self.elapsed.raw())])
        };
        TransitionDelta {
            boundary: BoundaryReason::ResourceInternal,
            diagnostic_boundaries: vec![BoundaryReason::ResourceInternal],
            time: Some(self.time.clone()),
            resource_operations: vec![self.operation.clone()],
            accounting: crate::engine_v2::AccountingDelta {
                elapsed: self.elapsed,
                active_resource_wall,
                ..crate::engine_v2::AccountingDelta::default()
            },
            ..TransitionDelta::default()
        }
    }
}
