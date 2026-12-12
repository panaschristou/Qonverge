use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use crate::engine_v2::foundation::{
    AdmissionRejection, AllocationId, DurationTick, EngineV2Error, InstanceId, LogicalOpId,
    ResourceId, Tick,
};

use super::arbiter::{
    append_allocation_signature, AdmissionDecision, Allocation, Arbiter, ResourceDelta,
    ResourceSignature,
};
use super::demand::{CapacityVector, ResourceDemand, WorkAmount};

mod rate;
mod server;

pub(crate) use rate::ExactWork;
pub use rate::WorkRate;
pub use server::DivisibleServer;
pub(crate) use server::{append_identity, append_optional_tick, append_rate};
#[cfg(test)]
use server::{
    divisible_active_set_projections, divisible_server_clones,
    reset_divisible_active_set_projections, reset_divisible_server_clones,
};
pub(super) use server::{DivisibleTransition, ServiceRecord};

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum ServiceStatus {
    Running,
    Paused,
    Completed,
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub(crate) struct ServiceRequest {
    pub instance: InstanceId,
    pub identity: LogicalOpId,
    pub work: WorkAmount,
    pub capacity: CapacityVector,
    pub priority: i32,
    pub weight: u32,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ActiveWork {
    pub instance: InstanceId,
    pub identity: LogicalOpId,
    pub remaining: WorkAmount,
    pub remaining_numerator: u128,
    pub remaining_denominator: u128,
    pub capacity: CapacityVector,
    pub priority: i32,
    pub weight: u32,
}

pub trait RateFunction: Send + Sync + fmt::Debug {
    fn rates(
        &self,
        capacity: CapacityVector,
        active: &[ActiveWork],
    ) -> Result<Vec<WorkRate>, EngineV2Error>;
    fn version(&self) -> u64;
    fn normalized_signature(&self) -> Vec<u8>;
    fn clone_box(&self) -> Box<dyn RateFunction>;
}

impl Clone for Box<dyn RateFunction> {
    fn clone(&self) -> Self {
        self.clone_box()
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct FairShareRate {
    total: WorkRate,
    version: u64,
}

impl FairShareRate {
    pub const fn new(total: WorkRate) -> Self {
        Self { total, version: 1 }
    }
}

impl RateFunction for FairShareRate {
    fn rates(
        &self,
        _capacity: CapacityVector,
        active: &[ActiveWork],
    ) -> Result<Vec<WorkRate>, EngineV2Error> {
        if active.is_empty() {
            return Ok(Vec::new());
        }
        let total_weight = active.iter().try_fold(0_u128, |sum, work| {
            if work.weight == 0 {
                return Err(EngineV2Error::InvalidRate(
                    "active work weight must be positive".to_string(),
                ));
            }
            sum.checked_add(u128::from(work.weight))
                .ok_or(EngineV2Error::WorkOverflow)
        })?;
        active
            .iter()
            .map(|work| {
                self.total
                    .multiply_ratio(u128::from(work.weight), total_weight)
            })
            .collect()
    }

    fn version(&self) -> u64 {
        self.version
    }

    fn normalized_signature(&self) -> Vec<u8> {
        let mut bytes = self.version.to_le_bytes().to_vec();
        append_rate(self.total, &mut bytes);
        bytes
    }

    fn clone_box(&self) -> Box<dyn RateFunction> {
        Box::new(*self)
    }
}

#[derive(Clone)]
pub enum ServiceModel {
    ReservedCapacity(WorkRate),
    RateShared(Box<dyn RateFunction>),
}

impl fmt::Debug for ServiceModel {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ReservedCapacity(rate) => formatter
                .debug_tuple("ReservedCapacity")
                .field(rate)
                .finish(),
            Self::RateShared(function) => formatter
                .debug_struct("RateShared")
                .field("version", &function.version())
                .finish(),
        }
    }
}

impl PartialEq for ServiceModel {
    fn eq(&self, other: &Self) -> bool {
        self.signature() == other.signature()
    }
}

impl Eq for ServiceModel {}

impl ServiceModel {
    fn rates(
        &self,
        capacity: CapacityVector,
        active: &[ActiveWork],
    ) -> Result<Vec<WorkRate>, EngineV2Error> {
        match self {
            Self::ReservedCapacity(rate) => Ok(vec![*rate; active.len()]),
            Self::RateShared(function) => function.rates(capacity, active),
        }
    }

    pub(super) fn signature(&self) -> Vec<u8> {
        match self {
            Self::ReservedCapacity(rate) => {
                let mut bytes = vec![0];
                append_rate(*rate, &mut bytes);
                bytes
            }
            Self::RateShared(function) => {
                let mut bytes = vec![1];
                bytes.extend_from_slice(&function.version().to_le_bytes());
                bytes.extend_from_slice(&function.normalized_signature());
                bytes
            }
        }
    }
}

#[cfg(test)]
#[path = "../tests/resource/divisible.rs"]
mod tests;
