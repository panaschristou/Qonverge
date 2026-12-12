use std::collections::VecDeque;
use std::ops::Range;

use smallvec::SmallVec;

use crate::engine_v2::resource::buffer::{
    BufferPendingDropEdit, BufferQueueEdit, BufferRecordEdit, BufferTransitionPlan,
};
use crate::engine_v2::resource::operation::{
    AllocationMappingEdit, AllocationOwner, ResourceEffect, ResourceOperationKind,
};
use crate::engine_v2::resource::route::{RouteAllocation, RouteLink, RouteLinkId};

use super::super::{
    resource_operation_invariant, set_mapping, Allocation, AllocationId, Arbiter, CapacityVector,
    EngineV2Error, InstanceId, PreparedResourceAdmissionAuthority, ResourceArbiter,
    ResourceBundleOperation, ResourceCatalog, ResourceDemand, ResourceId, ResourceOperationOutcome,
    Tick,
};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct CompactAdmissionHeader {
    instance: InstanceId,
    advance_frontier: Tick,
    next_allocation_before: u64,
    next_allocation_after: u64,
    next_boundary: Option<Tick>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct RouteUsageEdit {
    link: RouteLinkId,
    before: CapacityVector,
    after: CapacityVector,
}

#[derive(Clone, Debug, Eq, PartialEq)]
enum CompactAdmissionEffect {
    Capacity {
        resource: ResourceId,
        before_revision: u64,
        used_before: CapacityVector,
        used_after: CapacityVector,
        allocation: usize,
    },
    Route {
        resource: ResourceId,
        before_revision: u64,
        topology_version: u64,
        now: Tick,
        path_links: Range<usize>,
        usage: Range<usize>,
        record: usize,
        next_boundary: Option<Tick>,
    },
    Buffer {
        resource: ResourceId,
        before_revision: u64,
        now_before: Tick,
        now_after: Tick,
        queue: Range<usize>,
        records: Range<usize>,
        pending_drops: Range<usize>,
        next_boundary: Option<Tick>,
    },
}

impl CompactAdmissionEffect {
    const fn resource(&self) -> ResourceId {
        match self {
            Self::Capacity { resource, .. }
            | Self::Route { resource, .. }
            | Self::Buffer { resource, .. } => *resource,
        }
    }

    const fn before_revision(&self) -> u64 {
        match self {
            Self::Capacity {
                before_revision, ..
            }
            | Self::Route {
                before_revision, ..
            }
            | Self::Buffer {
                before_revision, ..
            } => *before_revision,
        }
    }
}

/// Reusable arbitrary-cardinality operand storage for one exact resource
/// admission.
///
/// Resource effects carry only scalar descriptors and ranges into pooled
/// arrays. Route and buffer cardinality therefore grow exactly as required
/// without inflating every effect enum or allocating one container per
/// touched resource.
#[derive(Debug, Default)]
pub(in crate::engine_v2) struct CompactResourceAdmission {
    header: Option<CompactAdmissionHeader>,
    allocations: Vec<Allocation>,
    effects: Vec<CompactAdmissionEffect>,
    route_path_links: Vec<RouteLink>,
    route_usage: Vec<RouteUsageEdit>,
    route_records: Vec<RouteAllocation>,
    buffer_queue: Vec<BufferQueueEdit>,
    buffer_records: Vec<BufferRecordEdit>,
    buffer_pending_drops: Vec<BufferPendingDropEdit>,
    planned_allocations: Vec<Option<Allocation>>,
    planned_effects: Vec<Option<CompactAdmissionEffect>>,
    boundary_overrides: Vec<(ResourceId, Option<Tick>)>,
}

#[derive(Debug)]
pub(in crate::engine_v2) struct PreparedCompactResourceAdmission {
    transaction: CompactResourceAdmission,
    authority: PreparedResourceAdmissionAuthority,
}

#[derive(Debug)]
pub(in crate::engine_v2) struct AppliedCompactResourceAdmission {
    transaction: CompactResourceAdmission,
}

impl CompactResourceAdmission {
    fn begin(&mut self, demand_count: usize) {
        self.header = None;
        self.allocations.clear();
        self.effects.clear();
        self.route_path_links.clear();
        self.route_usage.clear();
        self.route_records.clear();
        self.buffer_queue.clear();
        self.buffer_records.clear();
        self.buffer_pending_drops.clear();
        self.boundary_overrides.clear();
        self.planned_allocations.clear();
        self.planned_allocations.resize_with(demand_count, || None);
        self.planned_effects.clear();
        self.planned_effects.resize_with(demand_count, || None);
    }

    fn insert_planned(
        &mut self,
        index: usize,
        allocation: Allocation,
        effect: CompactAdmissionEffect,
    ) -> Result<(), EngineV2Error> {
        let allocation_slot = self.planned_allocations.get_mut(index).ok_or_else(|| {
            resource_operation_invariant("compact admission output index is out of bounds")
        })?;
        let effect_slot = self.planned_effects.get_mut(index).ok_or_else(|| {
            resource_operation_invariant("compact admission effect index is out of bounds")
        })?;
        if allocation_slot.is_some() || effect_slot.is_some() {
            return Err(resource_operation_invariant(
                "compact admission planned one demand more than once",
            ));
        }
        *allocation_slot = Some(allocation);
        *effect_slot = Some(effect);
        Ok(())
    }

    fn finish_planned(&mut self) -> Result<(), EngineV2Error> {
        self.allocations.reserve(self.planned_allocations.len());
        self.effects.reserve(self.planned_effects.len());
        for allocation in &mut self.planned_allocations {
            self.allocations.push(allocation.take().ok_or_else(|| {
                resource_operation_invariant("compact admission omitted an allocation")
            })?);
        }
        for effect in &mut self.planned_effects {
            self.effects.push(effect.take().ok_or_else(|| {
                resource_operation_invariant("compact admission omitted a resource effect")
            })?);
        }
        self.planned_allocations.clear();
        self.planned_effects.clear();
        Ok(())
    }

    fn header(&self) -> &CompactAdmissionHeader {
        self.header
            .as_ref()
            .expect("prepared compact admission has a sealed header")
    }

    pub(in crate::engine_v2) fn allocations(&self) -> &[Allocation] {
        &self.allocations
    }

    pub(in crate::engine_v2) fn allocation_frontier(&self) -> (u64, u64) {
        (
            self.header().next_allocation_before,
            self.header().next_allocation_after,
        )
    }

    pub(in crate::engine_v2) fn instance(&self) -> InstanceId {
        self.header().instance
    }

    pub(in crate::engine_v2) fn update_allocation_count(
        &self,
        current: usize,
    ) -> Result<usize, EngineV2Error> {
        current
            .checked_add(self.allocations.len())
            .ok_or(EngineV2Error::IdentityOverflow(
                "compact resource allocation count",
            ))
    }

    pub(in crate::engine_v2) fn matches_admission(&self, instance: InstanceId) -> bool {
        self.header().instance == instance
            && self
                .allocations
                .iter()
                .all(|allocation| allocation.instance == instance)
            && self.allocations.len() == self.effects.len()
    }

    fn materialize_operation(&self) -> ResourceBundleOperation {
        let header = *self.header();
        let effects = self
            .effects
            .iter()
            .map(|effect| match effect {
                CompactAdmissionEffect::Capacity {
                    resource,
                    before_revision,
                    used_before,
                    used_after,
                    allocation,
                } => ResourceEffect::from_flat_capacity_admission(
                    *resource,
                    *before_revision,
                    *used_before,
                    *used_after,
                    self.allocations[*allocation].clone(),
                ),
                CompactAdmissionEffect::Route {
                    resource,
                    before_revision,
                    topology_version,
                    now,
                    path_links,
                    usage,
                    record,
                    ..
                } => ResourceEffect::from_flat_route_admission(
                    *resource,
                    *before_revision,
                    *topology_version,
                    self.route_path_links[path_links.clone()].to_vec(),
                    *now,
                    self.route_usage[usage.clone()]
                        .iter()
                        .map(|edit| (edit.link, edit.before, edit.after))
                        .collect(),
                    self.route_records[*record].allocation.id,
                    self.route_records[*record].clone(),
                ),
                CompactAdmissionEffect::Buffer {
                    resource,
                    before_revision,
                    now_before,
                    now_after,
                    queue,
                    records,
                    pending_drops,
                    next_boundary,
                } => ResourceEffect::from_flat_buffer_admission(
                    *resource,
                    *before_revision,
                    BufferTransitionPlan {
                        now_before: *now_before,
                        now_after: *now_after,
                        queue: self.buffer_queue[queue.clone()].to_vec(),
                        records: self.buffer_records[records.clone()].to_vec(),
                        pending_drops: self.buffer_pending_drops[pending_drops.clone()].to_vec(),
                        next_boundary: *next_boundary,
                    },
                ),
            })
            .collect::<Vec<_>>();
        let mappings = self
            .allocations
            .iter()
            .map(|allocation| AllocationMappingEdit {
                allocation: allocation.id,
                before: None,
                after: Some(AllocationOwner::from_allocation(allocation)),
            })
            .collect();
        ResourceBundleOperation {
            kind: ResourceOperationKind::Admit,
            instance: Some(header.instance),
            outcome: ResourceOperationOutcome {
                started: self.allocations.clone(),
                next_boundary: header.next_boundary,
                ..ResourceOperationOutcome::default()
            },
            allocations: self.allocations.clone(),
            advance_frontier_before: header.advance_frontier,
            advance_frontier_after: header.advance_frontier,
            next_allocation_before: header.next_allocation_before,
            next_allocation_after: header.next_allocation_after,
            effects,
            mappings,
        }
    }

    fn apply_preflighted(&self, catalog: &mut ResourceCatalog, forward: bool) {
        for offset in 0..self.effects.len() {
            let index = if forward {
                offset
            } else {
                self.effects.len() - 1 - offset
            };
            let effect = &self.effects[index];
            let resource = effect.resource();
            let entry = catalog
                .resources
                .get_mut(&resource)
                .expect("compact admission authority retained every resource");
            debug_assert_eq!(
                entry.revision,
                if forward {
                    effect.before_revision()
                } else {
                    effect.before_revision() + 1
                }
            );
            match (effect, &mut entry.arbiter) {
                (
                    CompactAdmissionEffect::Capacity {
                        used_before,
                        used_after,
                        allocation,
                        ..
                    },
                    ResourceArbiter::Capacity(arbiter),
                ) => {
                    let allocation = &self.allocations[*allocation];
                    if forward {
                        arbiter.used = *used_after;
                        let replaced = arbiter
                            .allocations
                            .insert(allocation.id, allocation.clone());
                        debug_assert!(replaced.is_none());
                    } else {
                        let removed = arbiter.allocations.remove(&allocation.id);
                        debug_assert_eq!(removed.as_ref(), Some(allocation));
                        arbiter.used = *used_before;
                    }
                }
                (
                    CompactAdmissionEffect::Route {
                        now, usage, record, ..
                    },
                    ResourceArbiter::Route(arbiter),
                ) => {
                    let record = &self.route_records[*record];
                    if forward {
                        arbiter.now = *now;
                        for edit in &self.route_usage[usage.clone()] {
                            arbiter.used.insert(edit.link, edit.after);
                        }
                        arbiter
                            .completion_index
                            .insert((record.completion_at, record.allocation.id));
                        let replaced = arbiter
                            .allocations
                            .insert(record.allocation.id, record.clone());
                        debug_assert!(replaced.is_none());
                    } else {
                        let removed = arbiter.allocations.remove(&record.allocation.id);
                        debug_assert_eq!(removed.as_ref(), Some(record));
                        arbiter
                            .completion_index
                            .remove(&(record.completion_at, record.allocation.id));
                        for edit in self.route_usage[usage.clone()].iter().rev() {
                            arbiter.used.insert(edit.link, edit.before);
                        }
                        arbiter.now = *now;
                    }
                }
                (
                    CompactAdmissionEffect::Buffer {
                        now_before,
                        now_after,
                        queue,
                        records,
                        pending_drops,
                        ..
                    },
                    ResourceArbiter::Buffer(arbiter),
                ) => {
                    apply_buffer_queue(
                        &mut arbiter.queue,
                        &self.buffer_queue[queue.clone()],
                        forward,
                    );
                    for edit in &self.buffer_records[records.clone()] {
                        let endpoint = if forward { &edit.after } else { &edit.before };
                        match endpoint {
                            Some(record) => {
                                arbiter.records.insert(edit.allocation, record.clone());
                            }
                            None => {
                                arbiter.records.remove(&edit.allocation);
                            }
                        }
                    }
                    for edit in &self.buffer_pending_drops[pending_drops.clone()] {
                        let present = if forward { edit.after } else { edit.before };
                        if present {
                            arbiter.pending_drops.insert(edit.allocation);
                        } else {
                            arbiter.pending_drops.remove(&edit.allocation);
                        }
                    }
                    arbiter.now = if forward { *now_after } else { *now_before };
                }
                _ => unreachable!("compact admission authority fixes the arbiter family"),
            }
            entry.revision = if forward {
                effect.before_revision() + 1
            } else {
                effect.before_revision()
            };
            let boundary = entry.arbiter.next_internal_boundary(Tick::ZERO);
            let active = entry.arbiter.has_active_clock();
            let occupancy = entry.arbiter.may_have_nonzero_used_capacity();
            catalog.boundary_index.set(resource, boundary);
            catalog.active_clock_index.set(resource, active);
            catalog.capacity_occupancy_index.set(resource, occupancy);
        }

        for offset in 0..self.allocations.len() {
            let index = if forward {
                offset
            } else {
                self.allocations.len() - 1 - offset
            };
            let allocation = &self.allocations[index];
            set_mapping(
                &mut catalog.allocation_owners,
                allocation.id,
                forward.then(|| AllocationOwner::from_allocation(allocation)),
            );
        }
        let header = self.header();
        catalog.advance_frontier = header.advance_frontier;
        catalog.next_allocation = if forward {
            header.next_allocation_after
        } else {
            header.next_allocation_before
        };
    }
}

impl PreparedCompactResourceAdmission {
    pub(in crate::engine_v2) fn allocations(&self) -> &[Allocation] {
        self.transaction.allocations()
    }

    pub(in crate::engine_v2) fn allocation_frontier(&self) -> (u64, u64) {
        self.transaction.allocation_frontier()
    }

    pub(in crate::engine_v2) fn instance(&self) -> InstanceId {
        self.transaction.instance()
    }

    pub(in crate::engine_v2) fn update_allocation_count(
        &self,
        current: usize,
    ) -> Result<usize, EngineV2Error> {
        self.transaction.update_allocation_count(current)
    }

    pub(in crate::engine_v2) fn matches_admission(&self, instance: InstanceId) -> bool {
        self.transaction.matches_admission(instance)
    }

    pub(in crate::engine_v2) fn materialize_operation(&self) -> ResourceBundleOperation {
        self.transaction.materialize_operation()
    }

    #[cfg(test)]
    pub(in crate::engine_v2) fn corrupt_next_boundary_for_test(&mut self) {
        self.transaction
            .header
            .as_mut()
            .expect("prepared compact admission has a header")
            .next_boundary = Some(Tick::new(i128::MAX).expect("maximum tick is valid"));
    }
}

impl AppliedCompactResourceAdmission {
    pub(in crate::engine_v2) fn allocations(&self) -> &[Allocation] {
        self.transaction.allocations()
    }

    pub(in crate::engine_v2) fn materialize_operation(&self) -> ResourceBundleOperation {
        self.transaction.materialize_operation()
    }

    pub(in crate::engine_v2) fn into_reusable_storage(self) -> CompactResourceAdmission {
        self.transaction
    }
}

impl ResourceCatalog {
    /// Plans the measured non-batch admission families directly into reusable
    /// flat storage. Unsupported arbiter families and inactive-clock rebases
    /// return `None` and retain the canonical rich planner as an exact
    /// fallback.
    pub(in crate::engine_v2) fn plan_compact_admit_atomic_reusing(
        &self,
        instance: InstanceId,
        demands: &[ResourceDemand],
        now: Tick,
        scratch: &mut CompactResourceAdmission,
    ) -> Result<Option<PreparedCompactResourceAdmission>, EngineV2Error> {
        #[cfg(test)]
        let stage_started = super::compact_admission_stage_snapshot();
        // Screen only for compact-path capability before doing canonical
        // validation. Any missing resource or clock fault is deliberately
        // deferred to the rich fallback so public error precedence remains
        // canonical and fallback admissions are validated exactly once.
        for demand in demands {
            let Some(entry) = self.resources.get(&demand.resource) else {
                #[cfg(test)]
                super::record_compact_admission_stage(
                    0,
                    stage_started,
                    super::compact_admission_stage_snapshot(),
                );
                return Ok(None);
            };
            if !matches!(
                entry.arbiter,
                ResourceArbiter::Capacity(_)
                    | ResourceArbiter::Route(_)
                    | ResourceArbiter::Buffer(_)
            ) {
                #[cfg(test)]
                super::record_compact_admission_stage(
                    0,
                    stage_started,
                    super::compact_admission_stage_snapshot(),
                );
                return Ok(None);
            }
            match self.planning_clock_at(demand.resource, entry, now) {
                Ok(clock) if !clock.needs_catch_up() => {}
                Ok(_) | Err(_) => {
                    #[cfg(test)]
                    super::record_compact_admission_stage(
                        0,
                        stage_started,
                        super::compact_admission_stage_snapshot(),
                    );
                    return Ok(None);
                }
            }
        }
        let canonical = self.validate_admit_atomic(demands)?;
        #[cfg(test)]
        let stage_finished = super::compact_admission_stage_snapshot();
        #[cfg(test)]
        super::record_compact_admission_stage(0, stage_started, stage_finished);

        #[cfg(test)]
        super::record_admission_planning_call();
        #[cfg(test)]
        let stage_started = stage_finished;
        scratch.begin(demands.len());
        #[cfg(test)]
        let stage_finished = super::compact_admission_stage_snapshot();
        #[cfg(test)]
        super::record_compact_admission_stage(1, stage_started, stage_finished);
        #[cfg(test)]
        let stage_started = stage_finished;
        let next_allocation_after = self
            .next_allocation
            .checked_add(
                u64::try_from(demands.len())
                    .map_err(|_| EngineV2Error::IdentityOverflow("allocation"))?,
            )
            .ok_or(EngineV2Error::IdentityOverflow("allocation"))?;
        let mut first_rejection = None;
        for &index in canonical.as_ref() {
            #[cfg(test)]
            {
                super::record_resource_entry_visit();
                super::record_admission_planning_resource_lookup();
            }
            let demand = demands.get(index).ok_or_else(|| {
                resource_operation_invariant("canonical compact admission index is out of bounds")
            })?;
            let entry = self
                .resources
                .get(&demand.resource)
                .ok_or_else(|| EngineV2Error::UnknownResource(demand.resource.0.to_string()))?;
            #[cfg(test)]
            super::record_admission_planning_arbiter(&entry.arbiter);
            entry.ensure_admission_available(demand.resource)?;
            let offset =
                u64::try_from(index).map_err(|_| EngineV2Error::IdentityOverflow("allocation"))?;
            let id = AllocationId(
                self.next_allocation
                    .checked_add(offset)
                    .ok_or(EngineV2Error::IdentityOverflow("allocation"))?,
            );
            let planned = match &entry.arbiter {
                ResourceArbiter::Capacity(arbiter) => arbiter
                    .plan_admission(id, instance, demand, now)
                    .and_then(|allocation| {
                        let used_after = arbiter.used.checked_add(allocation.capacity)?;
                        Ok((
                            allocation.clone(),
                            CompactAdmissionEffect::Capacity {
                                resource: demand.resource,
                                before_revision: entry.revision,
                                used_before: arbiter.used,
                                used_after,
                                allocation: index,
                            },
                        ))
                    }),
                ResourceArbiter::Route(arbiter) => arbiter
                    .plan_admission(id, instance, demand, now)
                    .into_result()
                    .and_then(|record| {
                        let path_start = scratch.route_path_links.len();
                        for link in &record.path {
                            scratch.route_path_links.push(
                                arbiter.links.get(link).copied().ok_or_else(|| {
                                    resource_operation_invariant(
                                        "compact route admission selected a missing topology link",
                                    )
                                })?,
                            );
                        }
                        let usage_start = scratch.route_usage.len();
                        for (link, reservation) in record.path.iter().zip(&record.reservations) {
                            let before = arbiter.used.get(link).copied().ok_or_else(|| {
                                resource_operation_invariant(
                                    "compact route admission selected a missing usage endpoint",
                                )
                            })?;
                            scratch.route_usage.push(RouteUsageEdit {
                                link: *link,
                                before,
                                after: before.checked_add(*reservation)?,
                            });
                        }
                        let next_boundary = arbiter
                            .next_internal_boundary(now)
                            .map_or(record.completion_at, |current| {
                                current.min(record.completion_at)
                            });
                        let allocation = record.allocation.clone();
                        let record_index = scratch.route_records.len();
                        scratch.route_records.push(record);
                        scratch
                            .boundary_overrides
                            .push((demand.resource, Some(next_boundary)));
                        Ok((
                            allocation,
                            CompactAdmissionEffect::Route {
                                resource: demand.resource,
                                before_revision: entry.revision,
                                topology_version: arbiter.topology_version,
                                now: arbiter.now,
                                path_links: path_start..scratch.route_path_links.len(),
                                usage: usage_start..scratch.route_usage.len(),
                                record: record_index,
                                next_boundary: Some(next_boundary),
                            },
                        ))
                    }),
                ResourceArbiter::Buffer(arbiter) => arbiter
                    .plan_admission(id, instance, demand, now)
                    .map(|plan| {
                        let transition = plan.transition;
                        let queue_start = scratch.buffer_queue.len();
                        scratch.buffer_queue.extend(transition.queue);
                        let records_start = scratch.buffer_records.len();
                        scratch.buffer_records.extend(transition.records);
                        let drops_start = scratch.buffer_pending_drops.len();
                        scratch
                            .buffer_pending_drops
                            .extend(transition.pending_drops);
                        scratch
                            .boundary_overrides
                            .push((demand.resource, transition.next_boundary));
                        (
                            plan.allocation,
                            CompactAdmissionEffect::Buffer {
                                resource: demand.resource,
                                before_revision: entry.revision,
                                now_before: transition.now_before,
                                now_after: transition.now_after,
                                queue: queue_start..scratch.buffer_queue.len(),
                                records: records_start..scratch.buffer_records.len(),
                                pending_drops: drops_start..scratch.buffer_pending_drops.len(),
                                next_boundary: transition.next_boundary,
                            },
                        )
                    }),
                _ => unreachable!("compact admission family was pre-screened"),
            };
            let (allocation, effect) = match planned {
                Ok(planned) => planned,
                Err(EngineV2Error::AdmissionRejected(rejection)) => {
                    first_rejection.get_or_insert(rejection);
                    continue;
                }
                Err(error) => return Err(error),
            };
            super::validate_planned_allocation(id, instance, demand.resource, &allocation)?;
            scratch.insert_planned(index, allocation, effect)?;
        }
        if let Some(rejection) = first_rejection {
            #[cfg(test)]
            super::record_compact_admission_stage(
                2,
                stage_started,
                super::compact_admission_stage_snapshot(),
            );
            return Err(EngineV2Error::AdmissionRejected(rejection));
        }
        #[cfg(test)]
        let stage_finished = super::compact_admission_stage_snapshot();
        #[cfg(test)]
        super::record_compact_admission_stage(2, stage_started, stage_finished);
        #[cfg(test)]
        let stage_started = stage_finished;
        scratch.finish_planned()?;
        super::validate_bundle_identity(instance, &scratch.allocations)?;
        scratch
            .boundary_overrides
            .sort_unstable_by_key(|entry| entry.0);
        let next_boundary = self
            .boundary_index
            .minimum_with_sorted_overrides(&scratch.boundary_overrides);
        scratch.header = Some(CompactAdmissionHeader {
            instance,
            advance_frontier: self.advance_frontier,
            next_allocation_before: self.next_allocation,
            next_allocation_after,
            next_boundary,
        });
        #[cfg(test)]
        let stage_finished = super::compact_admission_stage_snapshot();
        #[cfg(test)]
        super::record_compact_admission_stage(3, stage_started, stage_finished);
        #[cfg(test)]
        let stage_started = stage_finished;

        let mut entries = SmallVec::new();
        for effect in &scratch.effects {
            let resource = effect.resource();
            let entry = self
                .resources
                .get(&resource)
                .cloned()
                .ok_or_else(|| EngineV2Error::UnknownResource(resource.0.to_string()))?;
            entries.push((resource, entry));
        }
        let mut mappings = SmallVec::new();
        for allocation in &scratch.allocations {
            let before = self.allocation_owners.get(&allocation.id).copied();
            if before.is_some() {
                return Err(resource_operation_invariant(
                    "compact admission allocation mapping is already resident",
                ));
            }
            mappings.push((allocation.id, before));
        }
        let authority = PreparedResourceAdmissionAuthority {
            advance_frontier: self.advance_frontier,
            next_allocation: self.next_allocation,
            entries,
            mappings,
        };
        #[cfg(test)]
        super::record_compact_admission_stage(
            4,
            stage_started,
            super::compact_admission_stage_snapshot(),
        );
        Ok(Some(PreparedCompactResourceAdmission {
            transaction: std::mem::take(scratch),
            authority,
        }))
    }

    fn validate_compact_resource_admission_authority(
        &self,
        prepared: &PreparedCompactResourceAdmission,
    ) -> Result<(), EngineV2Error> {
        let transaction = &prepared.transaction;
        let header = transaction.header();
        let authority = &prepared.authority;
        if header.advance_frontier != authority.advance_frontier
            || header.next_allocation_before != authority.next_allocation
            || self.advance_frontier != authority.advance_frontier
            || self.next_allocation != authority.next_allocation
            || transaction.effects.len() != authority.entries.len()
            || transaction.allocations.len() != authority.mappings.len()
        {
            return Err(resource_operation_invariant(
                "compact admission resource frontier is stale",
            ));
        }
        for (effect, (resource, prepared_entry)) in
            transaction.effects.iter().zip(&authority.entries)
        {
            if effect.resource() != *resource {
                return Err(resource_operation_invariant(
                    "compact admission resource generation shape changed",
                ));
            }
            let current = self
                .resources
                .get(resource)
                .ok_or_else(|| EngineV2Error::UnknownResource(resource.0.to_string()))?;
            if !current.shares_storage_with(prepared_entry)
                || current.revision != effect.before_revision()
            {
                return Err(resource_operation_invariant(
                    "compact admission resource generation is stale",
                ));
            }
            current.ensure_admission_available(*resource)?;
            if self.boundary_index.get(*resource)
                != current.arbiter.next_internal_boundary(Tick::ZERO)
            {
                return Err(resource_operation_invariant(
                    "compact admission resource boundary index diverged",
                ));
            }
            self.active_clock_index
                .validate_resource(*resource, &current.arbiter)
                .map_err(|_| {
                    resource_operation_invariant("compact admission active-clock index diverged")
                })?;
        }
        for (allocation, (prepared_id, prepared_owner)) in
            transaction.allocations.iter().zip(&authority.mappings)
        {
            if allocation.id != *prepared_id
                || prepared_owner.is_some()
                || self.allocation_owners.get(prepared_id).copied() != *prepared_owner
            {
                return Err(resource_operation_invariant(
                    "compact admission allocation mapping is stale",
                ));
            }
        }
        Ok(())
    }

    pub(in crate::engine_v2) fn commit_prepared_compact_resource_admission(
        &mut self,
        prepared: PreparedCompactResourceAdmission,
        prefix: Option<&ResourceBundleOperation>,
    ) -> Result<AppliedCompactResourceAdmission, EngineV2Error> {
        self.validate_compact_resource_admission_authority(&prepared)?;
        let PreparedCompactResourceAdmission {
            transaction,
            authority,
        } = prepared;
        drop(authority);

        if let Some(prefix) = prefix {
            self.commit_bundle_operation(prefix);
            if self.boundary_index.minimum() != prefix.outcome.next_boundary {
                self.revert_bundle_operation_preflighted(prefix);
                return Err(resource_operation_invariant(
                    "compact admission prefix global next boundary is stale",
                ));
            }
        }
        transaction.apply_preflighted(self, true);
        if self.boundary_index.minimum() != transaction.header().next_boundary {
            transaction.apply_preflighted(self, false);
            if let Some(prefix) = prefix {
                self.revert_bundle_operation_preflighted(prefix);
            }
            return Err(resource_operation_invariant(
                "compact admission global next boundary is stale",
            ));
        }
        Ok(AppliedCompactResourceAdmission { transaction })
    }

    pub(in crate::engine_v2) fn revert_applied_compact_resource_admission(
        &mut self,
        applied: &AppliedCompactResourceAdmission,
    ) {
        applied.transaction.apply_preflighted(self, false);
    }
}

fn apply_buffer_queue(
    queue: &mut VecDeque<AllocationId>,
    edits: &[BufferQueueEdit],
    forward: bool,
) {
    let mut removals = edits
        .iter()
        .filter_map(|edit| {
            let position = if forward {
                edit.before_position
            } else {
                edit.after_position
            };
            position.map(|position| (position, edit.allocation))
        })
        .collect::<SmallVec<[(usize, AllocationId); 8]>>();
    removals.sort_by_key(|(position, _)| std::cmp::Reverse(*position));
    for (position, expected) in removals {
        let removed = queue
            .remove(position)
            .expect("compact buffer admission preflight validated queue removal");
        debug_assert_eq!(removed, expected);
    }

    let mut insertions = edits
        .iter()
        .filter_map(|edit| {
            let position = if forward {
                edit.after_position
            } else {
                edit.before_position
            };
            position.map(|position| (position, edit.allocation))
        })
        .collect::<SmallVec<[(usize, AllocationId); 8]>>();
    insertions.sort_by_key(|(position, _)| *position);
    for (position, allocation) in insertions {
        queue.insert(position, allocation);
    }
}
