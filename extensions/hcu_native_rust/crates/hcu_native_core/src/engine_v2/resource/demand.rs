use crate::engine_v2::foundation::{
    limits::CanonicalSignatureSink, CohortId, DurationTick, EngineV2Error, LaneId, LockId,
    LogicalOpId, ResourceId, TokenId,
};

use super::route::{RouteEndpointId, RoutePolicy};

#[derive(Clone, Copy, Debug, Default, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct WorkAmount(pub u128);

impl WorkAmount {
    pub const ZERO: Self = Self(0);

    pub const fn new(raw: u128) -> Self {
        Self(raw)
    }

    pub const fn raw(self) -> u128 {
        self.0
    }
}

#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct ServiceDemand {
    pub identity: LogicalOpId,
    pub work: WorkAmount,
    pub priority: i32,
    pub weight: u32,
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct RouteDemand {
    pub source: RouteEndpointId,
    pub destination: RouteEndpointId,
    pub payload_bytes: u64,
    pub policy: RoutePolicy,
    pub exclusive: bool,
    pub duration_override: Option<DurationTick>,
}

impl RouteDemand {
    pub const fn new(source: RouteEndpointId, destination: RouteEndpointId) -> Self {
        Self {
            source,
            destination,
            payload_bytes: 0,
            policy: RoutePolicy::ShortestPathLatency,
            exclusive: false,
            duration_override: None,
        }
    }

    pub const fn with_transfer(mut self, payload_bytes: u64, policy: RoutePolicy) -> Self {
        self.payload_bytes = payload_bytes;
        self.policy = policy;
        self.exclusive = true;
        self
    }

    pub const fn with_duration_override(mut self, duration: Option<DurationTick>) -> Self {
        self.duration_override = duration;
        self
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct BatchDemand {
    pub compatibility: CohortId,
    pub work: WorkAmount,
}

impl BatchDemand {
    pub const fn new(compatibility: CohortId) -> Self {
        Self {
            compatibility,
            work: WorkAmount::ZERO,
        }
    }

    pub const fn with_work(mut self, work: WorkAmount) -> Self {
        self.work = work;
        self
    }
}

impl ServiceDemand {
    pub fn new(identity: LogicalOpId, work: WorkAmount) -> Self {
        Self {
            identity,
            work,
            priority: 0,
            weight: 1,
        }
    }

    pub const fn with_priority(mut self, priority: i32) -> Self {
        self.priority = priority;
        self
    }

    pub fn with_weight(mut self, weight: u32) -> Result<Self, EngineV2Error> {
        if weight == 0 {
            return Err(EngineV2Error::InvalidRate(
                "service weight must be positive".to_string(),
            ));
        }
        self.weight = weight;
        Ok(self)
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct CapacityVector {
    pub lanes: u32,
    pub compute_milli: u32,
    pub memory_bytes: u64,
    pub bandwidth_bytes_per_s: u64,
    pub qubits: u32,
}

impl CapacityVector {
    pub const ZERO: Self = Self::new(0, 0, 0, 0, 0);

    pub const fn new(
        lanes: u32,
        compute_milli: u32,
        memory_bytes: u64,
        bandwidth_bytes_per_s: u64,
        qubits: u32,
    ) -> Self {
        Self {
            lanes,
            compute_milli,
            memory_bytes,
            bandwidth_bytes_per_s,
            qubits,
        }
    }

    pub fn checked_add(self, other: Self) -> Result<Self, EngineV2Error> {
        Ok(Self {
            lanes: self
                .lanes
                .checked_add(other.lanes)
                .ok_or(EngineV2Error::CapacityOverflow)?,
            compute_milli: self
                .compute_milli
                .checked_add(other.compute_milli)
                .ok_or(EngineV2Error::CapacityOverflow)?,
            memory_bytes: self
                .memory_bytes
                .checked_add(other.memory_bytes)
                .ok_or(EngineV2Error::CapacityOverflow)?,
            bandwidth_bytes_per_s: self
                .bandwidth_bytes_per_s
                .checked_add(other.bandwidth_bytes_per_s)
                .ok_or(EngineV2Error::CapacityOverflow)?,
            qubits: self
                .qubits
                .checked_add(other.qubits)
                .ok_or(EngineV2Error::CapacityOverflow)?,
        })
    }

    pub fn checked_sub(self, other: Self) -> Result<Self, EngineV2Error> {
        Ok(Self {
            lanes: self
                .lanes
                .checked_sub(other.lanes)
                .ok_or(EngineV2Error::CapacityUnderflow)?,
            compute_milli: self
                .compute_milli
                .checked_sub(other.compute_milli)
                .ok_or(EngineV2Error::CapacityUnderflow)?,
            memory_bytes: self
                .memory_bytes
                .checked_sub(other.memory_bytes)
                .ok_or(EngineV2Error::CapacityUnderflow)?,
            bandwidth_bytes_per_s: self
                .bandwidth_bytes_per_s
                .checked_sub(other.bandwidth_bytes_per_s)
                .ok_or(EngineV2Error::CapacityUnderflow)?,
            qubits: self
                .qubits
                .checked_sub(other.qubits)
                .ok_or(EngineV2Error::CapacityUnderflow)?,
        })
    }

    pub fn can_fit(self, used: Self, demand: Self) -> bool {
        let Ok(next) = used.checked_add(demand) else {
            return false;
        };
        next.lanes <= self.lanes
            && next.compute_milli <= self.compute_milli
            && next.memory_bytes <= self.memory_bytes
            && next.bandwidth_bytes_per_s <= self.bandwidth_bytes_per_s
            && next.qubits <= self.qubits
    }

    pub(crate) fn append_signature(self, signature: &mut Vec<u8>) {
        self.encode_signature(signature)
            .expect("Vec-backed capacity-vector signatures are infallible");
    }

    pub(crate) fn encode_signature(
        self,
        sink: &mut dyn CanonicalSignatureSink,
    ) -> Result<(), EngineV2Error> {
        sink.write_u32(self.lanes)?;
        sink.write_u32(self.compute_milli)?;
        sink.write_u64(self.memory_bytes)?;
        sink.write_u64(self.bandwidth_bytes_per_s)?;
        sink.write_u32(self.qubits)
    }
}

#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct ResourceDemand {
    pub resource: ResourceId,
    pub capacity: CapacityVector,
    pub preferred_lane: Option<LaneId>,
    pub affinity: Option<LogicalOpId>,
    pub service: Option<ServiceDemand>,
    pub lock: Option<LockId>,
    pub token: Option<TokenId>,
    pub route: Option<RouteDemand>,
    pub batch: Option<BatchDemand>,
}

impl ResourceDemand {
    pub const fn new(resource: ResourceId, capacity: CapacityVector) -> Self {
        Self {
            resource,
            capacity,
            preferred_lane: None,
            affinity: None,
            service: None,
            lock: None,
            token: None,
            route: None,
            batch: None,
        }
    }

    pub const fn with_preferred_lane(mut self, lane: LaneId) -> Self {
        self.preferred_lane = Some(lane);
        self
    }

    pub fn with_affinity(mut self, affinity: LogicalOpId) -> Self {
        self.affinity = Some(affinity);
        self
    }

    pub fn with_service(mut self, service: ServiceDemand) -> Self {
        self.service = Some(service);
        self
    }

    pub const fn with_lock(mut self, lock: LockId) -> Self {
        self.lock = Some(lock);
        self
    }

    pub const fn with_token(mut self, token: TokenId) -> Self {
        self.token = Some(token);
        self
    }

    pub const fn with_route(mut self, route: RouteDemand) -> Self {
        self.route = Some(route);
        self
    }

    pub const fn with_batch(mut self, batch: BatchDemand) -> Self {
        self.batch = Some(batch);
        self
    }

    pub(crate) fn has_specialized_metadata(&self) -> bool {
        self.lock.is_some() || self.token.is_some() || self.route.is_some() || self.batch.is_some()
    }

    #[cfg(test)]
    pub(crate) fn append_signature(&self, bytes: &mut Vec<u8>) {
        self.encode_signature(bytes)
            .expect("Vec-backed resource-demand signatures are infallible");
    }

    pub(crate) fn encode_signature(
        &self,
        sink: &mut dyn CanonicalSignatureSink,
    ) -> Result<(), EngineV2Error> {
        sink.write_u32(self.resource.0)?;
        self.capacity.encode_signature(sink)?;
        encode_option_u16(sink, self.preferred_lane.map(|lane| lane.0))?;
        encode_option_identity(sink, self.affinity.as_ref())?;
        match &self.service {
            Some(service) => {
                sink.write_u8(1)?;
                encode_identity(sink, &service.identity)?;
                sink.write_u128(service.work.raw())?;
                sink.write_bytes(&service.priority.to_le_bytes())?;
                sink.write_u32(service.weight)?;
            }
            None => sink.write_u8(0)?,
        }
        encode_option_u32(sink, self.lock.map(|lock| lock.0))?;
        encode_option_u64(sink, self.token.map(|token| token.0))?;
        match self.route {
            Some(route) => {
                sink.write_u8(1)?;
                sink.write_u32(route.source.0)?;
                sink.write_u32(route.destination.0)?;
                sink.write_u64(route.payload_bytes)?;
                sink.write_u8(route.policy.tag())?;
                sink.write_u8(u8::from(route.exclusive))?;
                match route.duration_override {
                    Some(duration) => {
                        sink.write_u8(1)?;
                        sink.write_i128(duration.raw())?;
                    }
                    None => sink.write_u8(0)?,
                }
            }
            None => sink.write_u8(0)?,
        }
        match self.batch {
            Some(batch) => {
                sink.write_u8(1)?;
                sink.write_u64(batch.compatibility.0)?;
                sink.write_u128(batch.work.raw())?;
            }
            None => sink.write_u8(0)?,
        }
        Ok(())
    }
}

fn encode_identity(
    sink: &mut dyn CanonicalSignatureSink,
    identity: &LogicalOpId,
) -> Result<(), EngineV2Error> {
    sink.write_i64(identity.job.0)?;
    sink.write_u32(identity.template.0)?;
    identity.scope.encode_signature(sink)?;
    sink.write_u64(identity.iteration)?;
    sink.write_u32(identity.branch)?;
    sink.write_u32(identity.attempt)?;
    sink.write_u64(identity.instance)
}

fn encode_option_identity(
    sink: &mut dyn CanonicalSignatureSink,
    identity: Option<&LogicalOpId>,
) -> Result<(), EngineV2Error> {
    match identity {
        Some(identity) => {
            sink.write_u8(1)?;
            encode_identity(sink, identity)
        }
        None => sink.write_u8(0),
    }
}

fn encode_option_u16(
    sink: &mut dyn CanonicalSignatureSink,
    value: Option<u16>,
) -> Result<(), EngineV2Error> {
    match value {
        Some(value) => {
            sink.write_u8(1)?;
            sink.write_u16(value)
        }
        None => sink.write_u8(0),
    }
}

fn encode_option_u32(
    sink: &mut dyn CanonicalSignatureSink,
    value: Option<u32>,
) -> Result<(), EngineV2Error> {
    match value {
        Some(value) => {
            sink.write_u8(1)?;
            sink.write_u32(value)
        }
        None => sink.write_u8(0),
    }
}

fn encode_option_u64(
    sink: &mut dyn CanonicalSignatureSink,
    value: Option<u64>,
) -> Result<(), EngineV2Error> {
    match value {
        Some(value) => {
            sink.write_u8(1)?;
            sink.write_u64(value)
        }
        None => sink.write_u8(0),
    }
}

#[cfg(test)]
#[path = "../tests/resource/demand.rs"]
mod tests;
