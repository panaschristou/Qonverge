use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::Arc;

#[cfg(test)]
use std::cell::Cell;
#[cfg(test)]
use std::{cmp::Reverse, collections::BinaryHeap};

mod compiled;

use compiled::CompiledRouteTopology;
#[cfg(test)]
use compiled::SelectedRoutePath;

use super::arbiter::{
    append_allocation_signature, AdmissionDecision, Allocation, Arbiter, ResourceDelta,
    ResourceSignature,
};
use super::demand::{CapacityVector, ResourceDemand, RouteDemand};
use crate::engine_v2::foundation::{
    AdmissionRejection, AdmissionResult, AllocationId, DurationTick, EngineV2Error, InstanceId,
    ResourceId, Tick, TICKS_PER_SECOND,
};

#[cfg(test)]
thread_local! {
    static ROUTE_SEARCH_EXPANSIONS: Cell<usize> = const { Cell::new(0) };
    static LEGACY_COMPILED_ROUTE_SEARCH_CONTROL: Cell<bool> = const { Cell::new(false) };
}

#[cfg(test)]
pub(crate) fn configure_route_search_for_test(legacy_control: bool) {
    ROUTE_SEARCH_EXPANSIONS.set(0);
    LEGACY_COMPILED_ROUTE_SEARCH_CONTROL.set(legacy_control);
}

#[cfg(test)]
pub(crate) fn route_search_expansions() -> usize {
    ROUTE_SEARCH_EXPANSIONS.get()
}

#[cfg(test)]
#[derive(Clone, Copy, Debug)]
pub(crate) enum RouteRecordTestMutation {
    SwapPath,
    DuplicateFirstLink,
    WrongSource,
    WrongDestination,
    WrongReservation,
    WrongDuration,
    WrongCompletion,
    WrongTopologyVersion,
    WrongAggregate,
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct RouteEndpointId(pub u32);

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct RouteLinkId(pub u32);

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum RoutePolicy {
    ShortestPathLatency,
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct TransferTemplate {
    pub stage: String,
    pub source: ResourceId,
    pub destination: ResourceId,
    pub payload_bytes: u64,
    pub route_policy: RoutePolicy,
    pub duration_override: Option<DurationTick>,
    pub persistent_output_buffer: Option<ResourceId>,
}

impl RoutePolicy {
    pub(crate) const fn tag(self) -> u8 {
        match self {
            Self::ShortestPathLatency => 0,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct RouteLink {
    pub id: RouteLinkId,
    pub source: RouteEndpointId,
    pub destination: RouteEndpointId,
    pub capacity: CapacityVector,
    pub latency: DurationTick,
}

impl RouteLink {
    pub const fn new(
        id: RouteLinkId,
        source: RouteEndpointId,
        destination: RouteEndpointId,
        capacity: CapacityVector,
    ) -> Self {
        Self {
            id,
            source,
            destination,
            capacity,
            latency: DurationTick::ZERO,
        }
    }

    pub const fn with_latency(mut self, latency: DurationTick) -> Self {
        self.latency = latency;
        self
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct RouteAllocation {
    pub(super) allocation: Allocation,
    pub(super) topology_version: u64,
    pub(super) source: RouteEndpointId,
    pub(super) destination: RouteEndpointId,
    pub(super) payload_bytes: u64,
    pub(super) policy: RoutePolicy,
    pub(super) exclusive: bool,
    pub(super) duration_override: Option<DurationTick>,
    pub(super) path: Vec<RouteLinkId>,
    pub(super) reservations: Vec<CapacityVector>,
    pub(super) duration: DurationTick,
    pub(super) completion_at: Tick,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct RoutePathAdmissionPlan {
    request: RouteDemand,
    path: Vec<RouteLinkId>,
    reservations: Vec<CapacityVector>,
    duration: DurationTick,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct RouteCompletionPlan {
    pub(super) allocation: RouteAllocation,
    pub(super) next_boundary: Option<Tick>,
}

#[cfg(test)]
impl RouteAllocation {
    pub(super) fn apply_test_mutation(&mut self, mutation: RouteRecordTestMutation) {
        match mutation {
            RouteRecordTestMutation::SwapPath => self.path.swap(0, 1),
            RouteRecordTestMutation::DuplicateFirstLink => self.path[1] = self.path[0],
            RouteRecordTestMutation::WrongSource => self.source = RouteEndpointId(u32::MAX),
            RouteRecordTestMutation::WrongDestination => {
                self.destination = RouteEndpointId(self.destination.0 - 1)
            }
            RouteRecordTestMutation::WrongReservation => {
                self.reservations[0] = CapacityVector::ZERO
            }
            RouteRecordTestMutation::WrongDuration => {
                self.duration = self
                    .duration
                    .checked_add(DurationTick::new(1).unwrap())
                    .unwrap()
            }
            RouteRecordTestMutation::WrongCompletion => {
                self.completion_at = self
                    .completion_at
                    .checked_add(DurationTick::new(1).unwrap())
                    .unwrap()
            }
            RouteRecordTestMutation::WrongTopologyVersion => self.topology_version += 1,
            RouteRecordTestMutation::WrongAggregate => {}
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RouteArbiter {
    pub(super) resource: ResourceId,
    pub(super) topology_version: u64,
    pub(super) now: Tick,
    pub(super) endpoints: BTreeSet<RouteEndpointId>,
    pub(super) links: BTreeMap<RouteLinkId, RouteLink>,
    pub(super) used: BTreeMap<RouteLinkId, CapacityVector>,
    pub(super) allocations: BTreeMap<AllocationId, RouteAllocation>,
    pub(super) completion_index: BTreeSet<(Tick, AllocationId)>,
    compiled_topology: Arc<CompiledRouteTopology>,
}

impl RouteArbiter {
    pub fn new(
        resource: ResourceId,
        topology_version: u64,
        links: Vec<RouteLink>,
    ) -> Result<Self, EngineV2Error> {
        let endpoints = links
            .iter()
            .flat_map(|link| [link.source, link.destination])
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        Self::with_endpoints(resource, topology_version, endpoints, links)
    }

    pub fn with_endpoints(
        resource: ResourceId,
        topology_version: u64,
        endpoints: Vec<RouteEndpointId>,
        links: Vec<RouteLink>,
    ) -> Result<Self, EngineV2Error> {
        let endpoint_count = endpoints.len();
        let endpoints = endpoints.into_iter().collect::<BTreeSet<_>>();
        if endpoints.len() != endpoint_count {
            return Err(EngineV2Error::ModelValidation(
                "route topology contains duplicate endpoint ids".to_string(),
            ));
        }
        let mut indexed = BTreeMap::new();
        let mut used = BTreeMap::new();
        for link in links {
            if link.source == link.destination {
                return Err(EngineV2Error::ModelValidation(format!(
                    "route link {} is a self-loop",
                    link.id.0
                )));
            }
            if !endpoints.contains(&link.source) || !endpoints.contains(&link.destination) {
                return Err(EngineV2Error::ModelValidation(format!(
                    "route link {} references an unknown endpoint",
                    link.id.0
                )));
            }
            if indexed.insert(link.id, link).is_some() {
                return Err(EngineV2Error::ModelValidation(format!(
                    "route link {} is duplicated",
                    link.id.0
                )));
            }
            used.insert(link.id, CapacityVector::ZERO);
        }
        let compiled_topology = Arc::new(CompiledRouteTopology::new(
            topology_version,
            &endpoints,
            &indexed,
        ));
        Ok(Self {
            resource,
            topology_version,
            now: Tick::ZERO,
            endpoints,
            links: indexed,
            used,
            allocations: BTreeMap::new(),
            completion_index: BTreeSet::new(),
            compiled_topology,
        })
    }

    pub fn path(&self, allocation: AllocationId) -> Result<Vec<RouteLinkId>, EngineV2Error> {
        self.allocations
            .get(&allocation)
            .map(|record| record.path.clone())
            .ok_or_else(|| EngineV2Error::KernelInvariant {
                phase: "resource-query",
                message: format!("allocation {} has no active route", allocation.0),
            })
    }

    pub fn topology_version(&self) -> u64 {
        self.topology_version
    }

    pub fn is_complete(&self, allocation: AllocationId) -> Result<bool, EngineV2Error> {
        self.allocations
            .get(&allocation)
            .map(|record| record.completion_at <= self.now)
            .ok_or_else(|| EngineV2Error::KernelInvariant {
                phase: "resource-query",
                message: format!("allocation {} has no active route", allocation.0),
            })
    }

    pub fn can_reach(&self, source: RouteEndpointId, destination: RouteEndpointId) -> bool {
        if source == destination {
            return self.endpoints.contains(&source);
        }
        let mut visited = BTreeSet::from([source]);
        let mut frontier = VecDeque::from([source]);
        while let Some(node) = frontier.pop_front() {
            for link in self.links.values().filter(|link| link.source == node) {
                if link.destination == destination {
                    return true;
                }
                if visited.insert(link.destination) {
                    frontier.push_back(link.destination);
                }
            }
        }
        false
    }

    fn require_current_tick(&self, requested: Tick) -> Result<(), EngineV2Error> {
        if requested == self.now {
            Ok(())
        } else {
            Err(EngineV2Error::ModelValidation(format!(
                "route arbiter {} is at tick {} but operation requested tick {}",
                self.resource.0,
                self.now.raw(),
                requested.raw()
            )))
        }
    }

    fn validate_demand(&self, demand: &ResourceDemand) -> Result<RouteDemand, String> {
        if demand.resource != self.resource {
            return Err(format!(
                "demand targets resource {} but route arbiter owns {}",
                demand.resource.0, self.resource.0
            ));
        }
        if demand.preferred_lane.is_some()
            || demand.service.is_some()
            || demand.lock.is_some()
            || demand.token.is_some()
            || demand.batch.is_some()
        {
            return Err("route demand contains incompatible resource metadata".to_string());
        }
        demand
            .route
            .ok_or_else(|| "route demand is missing endpoints".to_string())
            .and_then(|request| {
                if !self.endpoints.contains(&request.source) {
                    return Err(format!("unknown route endpoint {}", request.source.0));
                }
                if !self.endpoints.contains(&request.destination) {
                    return Err(format!("unknown route endpoint {}", request.destination.0));
                }
                Ok(request)
            })
    }

    fn path_admission_plan(
        &self,
        demand: &ResourceDemand,
    ) -> AdmissionResult<RoutePathAdmissionPlan> {
        let request = match self.validate_demand(demand) {
            Ok(request) => request,
            Err(message) => {
                return AdmissionResult::Fault(EngineV2Error::ModelValidation(message));
            }
        };
        let selected = match self.select_path(request, demand.capacity) {
            Ok(selected) => selected,
            Err(error) => return AdmissionResult::Fault(error),
        };
        let Some((path, base_duration)) = selected else {
            return AdmissionResult::Rejected(AdmissionRejection::RouteUnavailable {
                resource: self.resource,
            });
        };
        let duration = request.duration_override.unwrap_or(base_duration);
        let reservations = path
            .iter()
            .map(|link| {
                self.links
                    .get(link)
                    .map(|link| {
                        if request.exclusive {
                            link.capacity
                        } else {
                            demand.capacity
                        }
                    })
                    .ok_or_else(|| EngineV2Error::KernelInvariant {
                        phase: "route-admission",
                        message: format!("route link {} disappeared", link.0),
                    })
            })
            .collect::<Result<Vec<_>, _>>();
        let reservations = match reservations {
            Ok(reservations) => reservations,
            Err(error) => return AdmissionResult::Fault(error),
        };
        AdmissionResult::Prepared(RoutePathAdmissionPlan {
            request,
            path,
            reservations,
            duration,
        })
    }

    pub(super) fn plan_admission(
        &self,
        id: AllocationId,
        instance: InstanceId,
        demand: &ResourceDemand,
        now: Tick,
    ) -> AdmissionResult<RouteAllocation> {
        if self.allocations.contains_key(&id) {
            return AdmissionResult::Fault(EngineV2Error::KernelInvariant {
                phase: "resource-admission",
                message: format!("duplicate allocation id {}", id.0),
            });
        }
        let plan = match self.path_admission_plan(demand) {
            AdmissionResult::Fault(error) => return AdmissionResult::Fault(error),
            plan => plan,
        };
        if now != self.now {
            return AdmissionResult::Rejected(AdmissionRejection::TimingUnavailable {
                resource: self.resource,
                current: self.now,
                requested: now,
            });
        }
        let plan = match plan {
            AdmissionResult::Prepared(plan) => plan,
            AdmissionResult::Rejected(rejection) => {
                return AdmissionResult::Rejected(rejection);
            }
            AdmissionResult::Fault(_) => unreachable!("route fault returned before timing check"),
        };
        let completion_at = match now.checked_add(plan.duration) {
            Ok(completion_at) => completion_at,
            Err(error) => return AdmissionResult::Fault(error),
        };
        AdmissionResult::Prepared(RouteAllocation {
            allocation: Allocation {
                id,
                resource: self.resource,
                instance,
                capacity: demand.capacity,
                lane: None,
                lock: None,
                affinity: demand.affinity.clone(),
                started_at: now,
            },
            topology_version: self.topology_version,
            source: plan.request.source,
            destination: plan.request.destination,
            payload_bytes: plan.request.payload_bytes,
            policy: plan.request.policy,
            exclusive: plan.request.exclusive,
            duration_override: plan.request.duration_override,
            path: plan.path,
            reservations: plan.reservations,
            duration: plan.duration,
            completion_at,
        })
    }

    pub(super) fn plan_completion(
        &self,
        allocation: &Allocation,
        now: Tick,
    ) -> Result<RouteCompletionPlan, EngineV2Error> {
        self.require_current_tick(now)?;
        let record = self
            .allocations
            .get(&allocation.id)
            .cloned()
            .ok_or_else(|| EngineV2Error::KernelInvariant {
                phase: "resource-completion",
                message: format!("allocation {} has no active route", allocation.id.0),
            })?;
        if record.allocation != *allocation {
            return Err(EngineV2Error::KernelInvariant {
                phase: "resource-completion",
                message: format!(
                    "allocation {} diverges from its active route allocation",
                    allocation.id.0
                ),
            });
        }
        if now < record.completion_at {
            return Err(EngineV2Error::AdmissionRejected(
                AdmissionRejection::TimingUnavailable {
                    resource: self.resource,
                    current: now,
                    requested: record.completion_at,
                },
            ));
        }
        Ok(RouteCompletionPlan {
            next_boundary: self
                .completion_index
                .iter()
                .find_map(|(at, id)| (*id != allocation.id).then_some(*at)),
            allocation: record,
        })
    }

    pub(super) fn plan_advance_to(&self, target: Tick) -> Result<ResourceDelta, EngineV2Error> {
        if target < self.now {
            return Err(EngineV2Error::TimeRegression {
                current: self.now.raw(),
                requested: target.raw(),
            });
        }
        if let Some(boundary) = self.next_internal_boundary(self.now) {
            if target > boundary {
                return Err(EngineV2Error::BoundaryCrossed {
                    boundary: boundary.raw(),
                    requested: target.raw(),
                });
            }
        }
        let completed = self
            .allocations
            .iter()
            .filter_map(|(id, record)| (record.completion_at <= target).then_some(*id))
            .collect();
        Ok(ResourceDelta {
            completed,
            next_boundary: self.next_internal_boundary(target),
            ..ResourceDelta::default()
        })
    }

    fn select_path(
        &self,
        request: RouteDemand,
        demand: CapacityVector,
    ) -> Result<Option<(Vec<RouteLinkId>, DurationTick)>, EngineV2Error> {
        self.select_path_with_usage(request, demand, &self.used, true)
    }

    pub(super) fn projected_transfer_duration(
        &self,
        request: RouteDemand,
    ) -> Result<DurationTick, EngineV2Error> {
        let demand = ResourceDemand::new(self.resource, CapacityVector::ZERO).with_route(request);
        let request = self
            .validate_demand(&demand)
            .map_err(EngineV2Error::ModelValidation)?;
        let unused = self
            .links
            .keys()
            .copied()
            .map(|link| (link, CapacityVector::ZERO))
            .collect();
        self.select_path_with_usage(request, CapacityVector::ZERO, &unused, false)?
            .map(|(_, duration)| request.duration_override.unwrap_or(duration))
            .ok_or_else(|| {
                EngineV2Error::ModelValidation(format!(
                    "route resource {} has no feasible static path",
                    self.resource.0
                ))
            })
    }

    fn select_path_with_usage(
        &self,
        request: RouteDemand,
        demand: CapacityVector,
        usage: &BTreeMap<RouteLinkId, CapacityVector>,
        track_search: bool,
    ) -> Result<Option<(Vec<RouteLinkId>, DurationTick)>, EngineV2Error> {
        #[cfg(test)]
        if LEGACY_COMPILED_ROUTE_SEARCH_CONTROL.get() {
            return self.select_path_with_usage_canonical(request, demand, usage, track_search);
        }
        let (selected, expansions) = self.compiled_topology.select_path(
            self.topology_version,
            request,
            demand,
            Some(usage),
            |link, payload_bytes| self.link_duration(link, payload_bytes),
        )?;
        #[cfg(test)]
        if track_search {
            ROUTE_SEARCH_EXPANSIONS.set(ROUTE_SEARCH_EXPANSIONS.get() + expansions);
        }
        #[cfg(not(test))]
        let _ = (track_search, expansions);
        Ok(selected)
    }

    #[cfg(test)]
    fn select_path_with_usage_canonical(
        &self,
        request: RouteDemand,
        demand: CapacityVector,
        usage: &BTreeMap<RouteLinkId, CapacityVector>,
        track_search: bool,
    ) -> Result<Option<(Vec<RouteLinkId>, DurationTick)>, EngineV2Error> {
        if request.source == request.destination {
            return Ok(Some((Vec::new(), DurationTick::ZERO)));
        }
        let initial = (DurationTick::ZERO, Vec::new());
        let mut best = BTreeMap::from([(request.source, initial.clone())]);
        let mut settled = BTreeSet::new();
        let mut frontier = BinaryHeap::from([Reverse((initial.0, initial.1, request.source))]);

        while let Some(Reverse((weight, path, node))) = frontier.pop() {
            if best
                .get(&node)
                .is_none_or(|(best_weight, best_path)| *best_weight != weight || best_path != &path)
                || !settled.insert(node)
            {
                continue;
            }
            #[cfg(test)]
            if track_search {
                ROUTE_SEARCH_EXPANSIONS.set(ROUTE_SEARCH_EXPANSIONS.get() + 1);
            }
            #[cfg(not(test))]
            let _ = track_search;
            if node == request.destination {
                return Ok(Some((path, weight)));
            }
            for link in self.links.values().filter(|link| link.source == node) {
                if settled.contains(&link.destination) {
                    continue;
                }
                let used = usage.get(&link.id).copied().unwrap_or_default();
                let reservation = if request.exclusive {
                    link.capacity
                } else {
                    demand
                };
                if !link.capacity.can_fit(used, reservation) {
                    continue;
                }
                let Ok(link_weight) = self.link_duration(link, request.payload_bytes) else {
                    continue;
                };
                let Ok(candidate_weight) = weight.checked_add(link_weight) else {
                    continue;
                };
                let mut candidate = path.clone();
                candidate.push(link.id);
                let candidate_label = (candidate_weight, candidate.clone());
                if best
                    .get(&link.destination)
                    .is_none_or(|current| candidate_label < *current)
                {
                    best.insert(link.destination, candidate_label);
                    frontier.push(Reverse((candidate_weight, candidate, link.destination)));
                }
            }
        }
        Ok(None)
    }

    #[cfg(test)]
    fn zero_route_usage_for_test(&self) -> BTreeMap<RouteLinkId, CapacityVector> {
        self.links
            .keys()
            .copied()
            .map(|link| (link, CapacityVector::ZERO))
            .collect()
    }

    #[cfg(test)]
    fn compiled_and_canonical_paths_for_test(
        &self,
        request: RouteDemand,
        demand: CapacityVector,
        usage: &BTreeMap<RouteLinkId, CapacityVector>,
    ) -> Result<(SelectedRoutePath, SelectedRoutePath), EngineV2Error> {
        let (compiled, _) = self.compiled_topology.select_path(
            self.topology_version,
            request,
            demand,
            Some(usage),
            |link, payload_bytes| self.link_duration(link, payload_bytes),
        )?;
        let canonical = self.select_path_with_usage_canonical(request, demand, usage, false)?;
        Ok((compiled, canonical))
    }

    #[cfg(test)]
    fn compiled_route_path_for_test(
        &self,
        request: RouteDemand,
        demand: CapacityVector,
        usage: &BTreeMap<RouteLinkId, CapacityVector>,
    ) -> Result<Option<(Vec<RouteLinkId>, DurationTick)>, EngineV2Error> {
        self.compiled_topology
            .select_path(
                self.topology_version,
                request,
                demand,
                Some(usage),
                |link, payload_bytes| self.link_duration(link, payload_bytes),
            )
            .map(|(selected, _)| selected)
    }

    #[cfg(test)]
    fn shares_compiled_topology_for_test(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.compiled_topology, &other.compiled_topology)
    }

    #[cfg(test)]
    fn invalidate_compiled_topology_revision_for_test(&mut self) {
        self.topology_version = self
            .compiled_topology
            .topology_version()
            .checked_add(1)
            .expect("test topology revision remains representable");
    }

    fn route_duration(
        &self,
        path: &[RouteLinkId],
        payload_bytes: u64,
    ) -> Result<DurationTick, EngineV2Error> {
        path.iter().try_fold(DurationTick::ZERO, |total, id| {
            let link = self
                .links
                .get(id)
                .ok_or_else(|| EngineV2Error::KernelInvariant {
                    phase: "route-admission",
                    message: format!("route link {} disappeared", id.0),
                })?;
            total.checked_add(self.link_duration(link, payload_bytes)?)
        })
    }

    fn link_duration(
        &self,
        link: &RouteLink,
        payload_bytes: u64,
    ) -> Result<DurationTick, EngineV2Error> {
        if payload_bytes == 0 {
            return Ok(link.latency);
        }
        let bandwidth = link.capacity.bandwidth_bytes_per_s;
        if bandwidth == 0 {
            return Err(EngineV2Error::ModelValidation(format!(
                "transfer route link {} requires positive bandwidth",
                link.id.0
            )));
        }
        let ticks_per_second =
            u128::try_from(TICKS_PER_SECOND).map_err(|_| EngineV2Error::TickOverflow)?;
        let numerator = u128::from(payload_bytes)
            .checked_mul(ticks_per_second)
            .ok_or(EngineV2Error::TickOverflow)?;
        let denominator = u128::from(bandwidth);
        let transfer = numerator
            .checked_add(denominator - 1)
            .ok_or(EngineV2Error::TickOverflow)?
            / denominator;
        let transfer = i128::try_from(transfer).map_err(|_| EngineV2Error::TickOverflow)?;
        link.latency.checked_add(DurationTick::new(transfer)?)
    }

    pub(super) fn validate(&self) -> Result<(), EngineV2Error> {
        let invalid = |message: &str| EngineV2Error::ModelValidation(message.to_string());
        if self.used.keys().copied().collect::<BTreeSet<_>>()
            != self.links.keys().copied().collect::<BTreeSet<_>>()
        {
            return Err(invalid("route usage keys diverge from immutable topology"));
        }
        let mut expected_used = self
            .links
            .keys()
            .copied()
            .map(|link| (link, CapacityVector::ZERO))
            .collect::<BTreeMap<_, _>>();
        for (id, record) in &self.allocations {
            if record.allocation.id != *id
                || record.allocation.resource != self.resource
                || record.topology_version != self.topology_version
                || !self.endpoints.contains(&record.source)
                || !self.endpoints.contains(&record.destination)
                || record.path.len() != record.reservations.len()
            {
                return Err(invalid("route allocation has a noncanonical identity"));
            }
            let mut endpoint = record.source;
            for (link_id, reservation) in record.path.iter().zip(&record.reservations) {
                let link = self
                    .links
                    .get(link_id)
                    .ok_or_else(|| invalid("route allocation references an unknown link"))?;
                let expected_reservation = if record.exclusive {
                    link.capacity
                } else {
                    record.allocation.capacity
                };
                if link.source != endpoint || *reservation != expected_reservation {
                    return Err(invalid(
                        "route allocation path or reservation is noncanonical",
                    ));
                }
                endpoint = link.destination;
                let used = expected_used
                    .get_mut(link_id)
                    .ok_or_else(|| invalid("route aggregate lost a topology link"))?;
                *used = used.checked_add(*reservation)?;
                if !link.capacity.can_fit(CapacityVector::ZERO, *used) {
                    return Err(invalid("route aggregate exceeds link capacity"));
                }
            }
            if endpoint != record.destination
                || (record.path.is_empty() && record.source != record.destination)
            {
                return Err(invalid("route allocation path has incorrect endpoints"));
            }
            let duration = record
                .duration_override
                .unwrap_or(self.route_duration(&record.path, record.payload_bytes)?);
            if duration != record.duration
                || record.allocation.started_at.checked_add(duration)? != record.completion_at
            {
                return Err(invalid("route allocation timing is noncanonical"));
            }
        }
        if self.used != expected_used {
            return Err(invalid(
                "route aggregate usage diverges from active reservations",
            ));
        }
        let expected_completion_index = self
            .allocations
            .iter()
            .map(|(allocation, record)| (record.completion_at, *allocation))
            .collect::<BTreeSet<_>>();
        if self.completion_index != expected_completion_index {
            return Err(invalid(
                "route completion index diverges from active allocations",
            ));
        }
        Ok(())
    }

    pub(super) fn validate_transfer(
        &self,
        allocation: AllocationId,
        transfer: &TransferTemplate,
    ) -> Result<(), EngineV2Error> {
        let record = self.allocations.get(&allocation).ok_or_else(|| {
            EngineV2Error::ModelValidation(
                "running transfer has no active route allocation".to_string(),
            )
        })?;
        if record.source != RouteEndpointId(transfer.source.0)
            || record.destination != RouteEndpointId(transfer.destination.0)
            || record.payload_bytes != transfer.payload_bytes
            || record.policy != transfer.route_policy
            || !record.exclusive
            || record.duration_override != transfer.duration_override
        {
            return Err(EngineV2Error::ModelValidation(
                "route allocation diverges from its transfer template".to_string(),
            ));
        }
        Ok(())
    }
}

fn route_record_matches_demand(
    record: &RouteAllocation,
    demand: &ResourceDemand,
    request: RouteDemand,
) -> bool {
    record.allocation.capacity == demand.capacity
        && record.allocation.affinity == demand.affinity
        && record.source == request.source
        && record.destination == request.destination
        && record.payload_bytes == request.payload_bytes
        && record.policy == request.policy
        && record.exclusive == request.exclusive
        && record.duration_override == request.duration_override
}

fn same_route_profile(record: &RouteAllocation, exemplar: &RouteAllocation) -> bool {
    record.topology_version == exemplar.topology_version
        && record.allocation.capacity == exemplar.allocation.capacity
        && record.allocation.affinity == exemplar.allocation.affinity
        && record.source == exemplar.source
        && record.destination == exemplar.destination
        && record.payload_bytes == exemplar.payload_bytes
        && record.policy == exemplar.policy
        && record.exclusive == exemplar.exclusive
        && record.duration_override == exemplar.duration_override
        && record.path == exemplar.path
        && record.reservations == exemplar.reservations
        && record.duration == exemplar.duration
}

fn route_demand_from_record(resource: ResourceId, record: &RouteAllocation) -> ResourceDemand {
    ResourceDemand::new(resource, record.allocation.capacity).with_route(RouteDemand {
        source: record.source,
        destination: record.destination,
        payload_bytes: record.payload_bytes,
        policy: record.policy,
        exclusive: record.exclusive,
        duration_override: record.duration_override,
    })
}

#[cfg(test)]
#[path = "../tests/resource/contracts/compiled_route.rs"]
mod compiled_route_tests;

impl Arbiter for RouteArbiter {
    fn resource_id(&self) -> ResourceId {
        self.resource
    }

    fn can_admit(&self, demand: &ResourceDemand) -> AdmissionDecision {
        self.path_admission_plan(demand).map(|_| ())
    }

    fn validate_admission(&self, demand: &ResourceDemand) -> Result<(), EngineV2Error> {
        self.validate()?;
        self.validate_demand(demand)
            .map(|_| ())
            .map_err(EngineV2Error::ModelValidation)
    }

    fn prepare_admission(
        &self,
        _instance: InstanceId,
        demand: &ResourceDemand,
        now: Tick,
    ) -> AdmissionDecision {
        let outcome = self.can_admit(demand);
        if matches!(&outcome, AdmissionDecision::Fault(_)) {
            return outcome;
        }
        if now != self.now {
            return AdmissionDecision::Rejected(AdmissionRejection::TimingUnavailable {
                resource: self.resource,
                current: self.now,
                requested: now,
            });
        }
        outcome
    }

    fn admit(
        &mut self,
        id: AllocationId,
        instance: InstanceId,
        demand: &ResourceDemand,
        now: Tick,
    ) -> Result<Allocation, EngineV2Error> {
        self.validate()?;
        let record = self
            .plan_admission(id, instance, demand, now)
            .into_result()?;
        let reservations =
            record
                .path
                .iter()
                .zip(&record.reservations)
                .map(|(link, reservation)| {
                    let current = self.used.get(link).copied().ok_or_else(|| {
                        EngineV2Error::KernelInvariant {
                            phase: "route-admission",
                            message: format!("route link {} disappeared", link.0),
                        }
                    })?;
                    Ok((*link, current.checked_add(*reservation)?))
                })
                .collect::<Result<Vec<_>, EngineV2Error>>()?;
        for (link, next) in reservations {
            self.used.insert(link, next);
        }
        let allocation = record.allocation.clone();
        self.completion_index.insert((record.completion_at, id));
        self.allocations.insert(id, record);
        self.validate()?;
        Ok(allocation)
    }

    fn complete(
        &mut self,
        allocation: AllocationId,
        now: Tick,
    ) -> Result<ResourceDelta, EngineV2Error> {
        self.require_current_tick(now)?;
        self.validate()?;
        let record = self.allocations.get(&allocation).cloned().ok_or_else(|| {
            EngineV2Error::KernelInvariant {
                phase: "resource-completion",
                message: format!("allocation {} has no active route", allocation.0),
            }
        })?;
        if now < record.completion_at {
            return Err(EngineV2Error::AdmissionRejected(
                AdmissionRejection::TimingUnavailable {
                    resource: self.resource,
                    current: now,
                    requested: record.completion_at,
                },
            ));
        }
        let releases =
            record
                .path
                .iter()
                .zip(&record.reservations)
                .map(|(link, reservation)| {
                    let current = self.used.get(link).copied().ok_or_else(|| {
                        EngineV2Error::KernelInvariant {
                            phase: "route-completion",
                            message: format!("route link {} disappeared", link.0),
                        }
                    })?;
                    Ok((*link, current.checked_sub(*reservation)?))
                })
                .collect::<Result<Vec<_>, EngineV2Error>>()?;
        for (link, next) in releases {
            self.used.insert(link, next);
        }
        self.allocations.remove(&allocation);
        self.completion_index
            .remove(&(record.completion_at, allocation));
        self.validate()?;
        Ok(ResourceDelta {
            released: vec![record.allocation],
            next_boundary: self.completion_index.first().map(|(at, _)| *at),
            ..ResourceDelta::default()
        })
    }

    fn advance_to(&mut self, target: Tick) -> Result<ResourceDelta, EngineV2Error> {
        self.validate()?;
        let delta = self.plan_advance_to(target)?;
        self.now = target;
        Ok(delta)
    }

    fn next_internal_boundary(&self, _now: Tick) -> Option<Tick> {
        self.completion_index.first().map(|(at, _)| *at)
    }

    fn normalized_signature(&self) -> ResourceSignature {
        let mut bytes = Vec::new();
        bytes.extend_from_slice(&self.resource.0.to_le_bytes());
        bytes.extend_from_slice(&self.topology_version.to_le_bytes());
        bytes.extend_from_slice(&self.now.raw().to_le_bytes());
        bytes.extend_from_slice(&(self.endpoints.len() as u64).to_le_bytes());
        for endpoint in &self.endpoints {
            bytes.extend_from_slice(&endpoint.0.to_le_bytes());
        }
        bytes.extend_from_slice(&(self.links.len() as u64).to_le_bytes());
        for (id, link) in &self.links {
            bytes.extend_from_slice(&id.0.to_le_bytes());
            bytes.extend_from_slice(&link.source.0.to_le_bytes());
            bytes.extend_from_slice(&link.destination.0.to_le_bytes());
            link.capacity.append_signature(&mut bytes);
            bytes.extend_from_slice(&link.latency.raw().to_le_bytes());
            self.used
                .get(id)
                .copied()
                .unwrap_or_default()
                .append_signature(&mut bytes);
        }
        bytes.extend_from_slice(&(self.allocations.len() as u64).to_le_bytes());
        for record in self.allocations.values() {
            append_allocation_signature(&record.allocation, &mut bytes);
            bytes.extend_from_slice(&record.topology_version.to_le_bytes());
            bytes.extend_from_slice(&record.source.0.to_le_bytes());
            bytes.extend_from_slice(&record.destination.0.to_le_bytes());
            bytes.extend_from_slice(&record.payload_bytes.to_le_bytes());
            bytes.push(record.policy.tag());
            bytes.push(u8::from(record.exclusive));
            match record.duration_override {
                Some(duration) => {
                    bytes.push(1);
                    bytes.extend_from_slice(&duration.raw().to_le_bytes());
                }
                None => bytes.push(0),
            }
            bytes.extend_from_slice(&(record.path.len() as u64).to_le_bytes());
            for link in &record.path {
                bytes.extend_from_slice(&link.0.to_le_bytes());
            }
            bytes.extend_from_slice(&(record.reservations.len() as u64).to_le_bytes());
            for reservation in &record.reservations {
                reservation.append_signature(&mut bytes);
            }
            bytes.extend_from_slice(&record.duration.raw().to_le_bytes());
            bytes.extend_from_slice(&record.completion_at.raw().to_le_bytes());
        }
        ResourceSignature(bytes)
    }
}
