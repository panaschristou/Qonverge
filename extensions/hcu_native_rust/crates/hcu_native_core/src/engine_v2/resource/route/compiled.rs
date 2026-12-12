use std::collections::{BTreeMap, BTreeSet};

use smallvec::SmallVec;

use super::{CapacityVector, RouteDemand, RouteEndpointId, RouteLink, RouteLinkId};
use crate::engine_v2::foundation::{DurationTick, EngineV2Error};

const INLINE_ROUTE_ENDPOINTS: usize = 16;
const INLINE_ROUTE_LINKS: usize = 32;
const INLINE_ROUTE_PATH: usize = 8;

type EndpointBlock = SmallVec<[RouteEndpointId; INLINE_ROUTE_ENDPOINTS]>;
type LinkBlock = SmallVec<[RouteLink; INLINE_ROUTE_LINKS]>;
type OffsetBlock = SmallVec<[usize; INLINE_ROUTE_ENDPOINTS + 1]>;
type LinkOrdinalBlock = SmallVec<[usize; INLINE_ROUTE_LINKS]>;
type RoutePath = SmallVec<[RouteLinkId; INLINE_ROUTE_PATH]>;
type RouteLabel = (DurationTick, RoutePath);
type BestBlock = SmallVec<[Option<RouteLabel>; INLINE_ROUTE_ENDPOINTS]>;
type SettledBlock = SmallVec<[bool; INLINE_ROUTE_ENDPOINTS]>;
type FrontierEntry = (DurationTick, RoutePath, RouteEndpointId);
type Frontier = SmallVec<[FrontierEntry; INLINE_ROUTE_ENDPOINTS]>;
pub(super) type SelectedRoutePath = Option<(Vec<RouteLinkId>, DurationTick)>;
type CompiledRouteSelection = (SelectedRoutePath, usize);

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct CompiledRouteTopology {
    topology_version: u64,
    endpoints: EndpointBlock,
    links: LinkBlock,
    outgoing_offsets: OffsetBlock,
    outgoing_links: LinkOrdinalBlock,
}

impl CompiledRouteTopology {
    pub(super) fn new(
        topology_version: u64,
        endpoints: &BTreeSet<RouteEndpointId>,
        links: &BTreeMap<RouteLinkId, RouteLink>,
    ) -> Self {
        let endpoints = endpoints.iter().copied().collect::<EndpointBlock>();
        let links = links.values().copied().collect::<LinkBlock>();
        let mut outgoing_offsets = OffsetBlock::with_capacity(endpoints.len() + 1);
        let mut outgoing_links = LinkOrdinalBlock::with_capacity(links.len());
        for endpoint in &endpoints {
            outgoing_offsets.push(outgoing_links.len());
            outgoing_links.extend(
                links
                    .iter()
                    .enumerate()
                    .filter_map(|(ordinal, link)| (link.source == *endpoint).then_some(ordinal)),
            );
        }
        outgoing_offsets.push(outgoing_links.len());
        Self {
            topology_version,
            endpoints,
            links,
            outgoing_offsets,
            outgoing_links,
        }
    }

    #[cfg(test)]
    pub(super) const fn topology_version(&self) -> u64 {
        self.topology_version
    }

    pub(super) fn select_path<F>(
        &self,
        current_topology_version: u64,
        request: RouteDemand,
        demand: CapacityVector,
        usage: Option<&BTreeMap<RouteLinkId, CapacityVector>>,
        mut link_duration: F,
    ) -> Result<CompiledRouteSelection, EngineV2Error>
    where
        F: FnMut(&RouteLink, u64) -> Result<DurationTick, EngineV2Error>,
    {
        if current_topology_version != self.topology_version {
            return Err(EngineV2Error::KernelInvariant {
                phase: "compiled-route-search",
                message: "compiled route topology revision is stale".to_string(),
            });
        }
        if request.source == request.destination {
            return Ok((Some((Vec::new(), DurationTick::ZERO)), 0));
        }
        let source = self.endpoint_slot(request.source)?;
        let destination = self.endpoint_slot(request.destination)?;
        let mut best = BestBlock::with_capacity(self.endpoints.len());
        best.resize_with(self.endpoints.len(), || None);
        let mut settled = SettledBlock::with_capacity(self.endpoints.len());
        settled.resize(self.endpoints.len(), false);
        let initial = (DurationTick::ZERO, RoutePath::new());
        best[source] = Some(initial.clone());
        let mut frontier = Frontier::new();
        frontier.push((initial.0, initial.1, request.source));
        let mut expansions = 0_usize;

        while let Some((weight, path, node)) = pop_min(&mut frontier) {
            let slot = self.endpoint_slot(node)?;
            if best[slot]
                .as_ref()
                .is_none_or(|(best_weight, best_path)| *best_weight != weight || best_path != &path)
                || settled[slot]
            {
                continue;
            }
            settled[slot] = true;
            expansions += 1;
            if slot == destination {
                return Ok((Some((path.into_vec(), weight)), expansions));
            }
            for ordinal in self.outgoing(slot) {
                let link = &self.links[*ordinal];
                let next = self.endpoint_slot(link.destination)?;
                if settled[next] {
                    continue;
                }
                let used = usage
                    .and_then(|usage| usage.get(&link.id))
                    .copied()
                    .unwrap_or_default();
                let reservation = if request.exclusive {
                    link.capacity
                } else {
                    demand
                };
                if !link.capacity.can_fit(used, reservation) {
                    continue;
                }
                let Ok(link_weight) = link_duration(link, request.payload_bytes) else {
                    continue;
                };
                let Ok(candidate_weight) = weight.checked_add(link_weight) else {
                    continue;
                };
                let mut candidate = path.clone();
                candidate.push(link.id);
                let candidate_label = (candidate_weight, candidate.clone());
                if best[next]
                    .as_ref()
                    .is_none_or(|current| candidate_label < *current)
                {
                    best[next] = Some(candidate_label);
                    frontier.push((candidate_weight, candidate, link.destination));
                }
            }
        }
        Ok((None, expansions))
    }

    fn endpoint_slot(&self, endpoint: RouteEndpointId) -> Result<usize, EngineV2Error> {
        self.endpoints
            .binary_search(&endpoint)
            .map_err(|_| EngineV2Error::KernelInvariant {
                phase: "compiled-route-search",
                message: format!("compiled route topology lost endpoint {}", endpoint.0),
            })
    }

    fn outgoing(&self, endpoint: usize) -> &[usize] {
        &self.outgoing_links[self.outgoing_offsets[endpoint]..self.outgoing_offsets[endpoint + 1]]
    }
}

fn pop_min(frontier: &mut Frontier) -> Option<FrontierEntry> {
    let ordinal = frontier
        .iter()
        .enumerate()
        .min_by(|(_, left), (_, right)| left.cmp(right))
        .map(|(ordinal, _)| ordinal)?;
    Some(frontier.swap_remove(ordinal))
}
