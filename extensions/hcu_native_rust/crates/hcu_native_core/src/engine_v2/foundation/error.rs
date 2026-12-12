use std::fmt;

use thiserror::Error;

use super::ids::{LaneId, LockId, ResourceId};
use super::time::Tick;

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum AdmissionRejection {
    ResourceUnavailable {
        resource: ResourceId,
    },
    CapacityUnavailable {
        resource: ResourceId,
    },
    LaneUnavailable {
        resource: ResourceId,
        preferred: Option<LaneId>,
    },
    PartitionUnavailable {
        resource: ResourceId,
        preferred: Option<LaneId>,
    },
    RouteUnavailable {
        resource: ResourceId,
    },
    OwnershipUnavailable {
        resource: ResourceId,
    },
    LockUnavailable {
        resource: ResourceId,
        lock: LockId,
    },
    BufferUnavailable {
        resource: ResourceId,
    },
    BatchUnavailable {
        resource: ResourceId,
    },
    TimingUnavailable {
        resource: ResourceId,
        current: Tick,
        requested: Tick,
    },
}

impl AdmissionRejection {
    pub const fn resource(&self) -> ResourceId {
        match self {
            Self::ResourceUnavailable { resource }
            | Self::CapacityUnavailable { resource }
            | Self::LaneUnavailable { resource, .. }
            | Self::PartitionUnavailable { resource, .. }
            | Self::RouteUnavailable { resource }
            | Self::OwnershipUnavailable { resource }
            | Self::LockUnavailable { resource, .. }
            | Self::BufferUnavailable { resource }
            | Self::BatchUnavailable { resource }
            | Self::TimingUnavailable { resource, .. } => *resource,
        }
    }
}

impl fmt::Display for AdmissionRejection {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ResourceUnavailable { resource } => {
                write!(formatter, "resource {} is draining", resource.0)
            }
            Self::CapacityUnavailable { resource } => {
                write!(
                    formatter,
                    "resource {} has insufficient capacity",
                    resource.0
                )
            }
            Self::LaneUnavailable {
                resource,
                preferred,
            } => match preferred {
                Some(lane) => write!(
                    formatter,
                    "resource {} has no available lane for preferred lane {}",
                    resource.0, lane.0
                ),
                None => write!(formatter, "resource {} has no available lane", resource.0),
            },
            Self::PartitionUnavailable {
                resource,
                preferred,
            } => match preferred {
                Some(partition) => write!(
                    formatter,
                    "resource {} has no available partition for preferred partition {}",
                    resource.0, partition.0
                ),
                None => write!(
                    formatter,
                    "resource {} has no compatible available partition",
                    resource.0
                ),
            },
            Self::RouteUnavailable { resource } => {
                write!(
                    formatter,
                    "resource {} has no currently feasible route",
                    resource.0
                )
            }
            Self::OwnershipUnavailable { resource } => {
                write!(
                    formatter,
                    "resource {} has conflicting ownership",
                    resource.0
                )
            }
            Self::LockUnavailable { resource, lock } => write!(
                formatter,
                "lock {} on resource {} is already held",
                lock.0, resource.0
            ),
            Self::BufferUnavailable { resource } => {
                write!(
                    formatter,
                    "buffer resource {} cannot accept another token",
                    resource.0
                )
            }
            Self::BatchUnavailable { resource } => {
                write!(
                    formatter,
                    "batch resource {} cannot accept another member",
                    resource.0
                )
            }
            Self::TimingUnavailable {
                resource,
                current,
                requested,
            } => write!(
                formatter,
                "resource {} is at tick {} and cannot admit at tick {}",
                resource.0,
                current.raw(),
                requested.raw()
            ),
        }
    }
}

#[derive(Debug)]
pub enum AdmissionResult<T> {
    Prepared(T),
    Rejected(AdmissionRejection),
    Fault(EngineV2Error),
}

impl<T> AdmissionResult<T> {
    pub const fn is_prepared(&self) -> bool {
        matches!(self, Self::Prepared(_))
    }

    pub const fn is_admitted(&self) -> bool {
        self.is_prepared()
    }

    pub fn map<U>(self, map: impl FnOnce(T) -> U) -> AdmissionResult<U> {
        match self {
            Self::Prepared(value) => AdmissionResult::Prepared(map(value)),
            Self::Rejected(rejection) => AdmissionResult::Rejected(rejection),
            Self::Fault(error) => AdmissionResult::Fault(error),
        }
    }

    pub fn into_result(self) -> Result<T, EngineV2Error> {
        match self {
            Self::Prepared(value) => Ok(value),
            Self::Rejected(rejection) => Err(EngineV2Error::AdmissionRejected(rejection)),
            Self::Fault(error) => Err(error),
        }
    }
}

impl<T> From<Result<T, EngineV2Error>> for AdmissionResult<T> {
    fn from(result: Result<T, EngineV2Error>) -> Self {
        match result {
            Ok(value) => Self::Prepared(value),
            Err(EngineV2Error::AdmissionRejected(rejection)) => Self::Rejected(rejection),
            Err(error) => Self::Fault(error),
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ConstructionLimitKind {
    Count,
    Depth,
    ComponentSignatureBytes,
    TemporaryBytes,
}

impl fmt::Display for ConstructionLimitKind {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::Count => "count",
            Self::Depth => "depth",
            Self::ComponentSignatureBytes => "component-signature bytes",
            Self::TemporaryBytes => "temporary bytes",
        })
    }
}

#[derive(Debug, Error)]
pub enum EngineV2Error {
    #[error("engine v2 execution is not connected")]
    NotReady,
    #[error("invalid floating-point time {0}")]
    InvalidTime(f64),
    #[error("negative tick {0}")]
    NegativeTick(i128),
    #[error("tick or metric arithmetic overflow")]
    TickOverflow,
    #[error("{0} identity counter overflow")]
    IdentityOverflow(&'static str),
    #[error("capacity arithmetic overflow")]
    CapacityOverflow,
    #[error("capacity arithmetic underflow")]
    CapacityUnderflow,
    #[error("work or rate arithmetic overflow")]
    WorkOverflow,
    #[error("invalid work rate: {0}")]
    InvalidRate(String),
    #[error("time regression from tick {current} to {requested}")]
    TimeRegression { current: i128, requested: i128 },
    #[error("advance to tick {requested} crosses scheduler boundary at tick {boundary}")]
    BoundaryCrossed { boundary: i128, requested: i128 },
    #[error("unknown resource {0}")]
    UnknownResource(String),
    #[error("unknown instance {0}")]
    UnknownInstance(u64),
    #[error("no scheduler boundary is available while work remains")]
    NoBoundary,
    #[error("resource admission rejected: {0}")]
    AdmissionRejected(AdmissionRejection),
    #[error("model validation failed: {0}")]
    ModelValidation(String),
    #[error("kernel invariant failed at {phase}: {message}")]
    KernelInvariant {
        phase: &'static str,
        message: String,
    },
    #[error("macro certificate construction failed: {0}")]
    CertificateConstruction(String),
    #[error(
        "{authority} construction {kind} request {requested} exceeds configured limit {limit}"
    )]
    ConstructionLimit {
        authority: &'static str,
        kind: ConstructionLimitKind,
        requested: u64,
        limit: u64,
    },
    #[error("{authority} signature encoded {actual} bytes instead of the expected {expected}")]
    SignatureLengthMismatch {
        authority: &'static str,
        expected: u64,
        actual: u64,
    },
    #[error("{authority} signature differs at byte offset {offset}")]
    SignatureMismatch {
        authority: &'static str,
        offset: u64,
    },
    #[error("macro certificate validation failed: {0}")]
    CertificateValidation(String),
    #[error("topology version changed from {expected} to {actual}")]
    TopologyVersion { expected: u64, actual: u64 },
    #[error("trace expansion exceeds configured row limit {0}")]
    TraceExpansionLimit(u64),
    #[error("observation target was not found: {0}")]
    ObservationTargetNotFound(String),
    #[error("observation target was already passed: {0}")]
    ObservationTargetPassed(String),
    #[error("observation target is ambiguous: {0}")]
    ObservationTargetAmbiguous(String),
    #[error("observation target is unreachable: {0}")]
    ObservationTargetUnreachable(String),
    #[error("observation archive failed: {0}")]
    ObservationArchive(String),
    #[error("random replay transcript contains a duplicate key")]
    RandomReplayDuplicateKey,
    #[error("random replay transcript is missing a recorded draw")]
    RandomReplayMissingDraw,
    #[error("random replay transcript contains an extra draw")]
    RandomReplayExtraDraw,
    #[error("random replay transcript uses a different algorithm")]
    RandomReplayWrongAlgorithm,
    #[error("random replay transcript uses a different seed authority")]
    RandomReplayWrongSeedAuthority,
    #[error("random replay transcript result does not match its signed draw")]
    RandomReplayForgedResult,
}
