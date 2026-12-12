use super::super::{EngineV2Error, ResourceId, Tick};

#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum TopologyChange {
    DrainResource {
        resource: ResourceId,
        recovery_at: Option<Tick>,
    },
    RecoverResource {
        resource: ResourceId,
    },
}

impl TopologyChange {
    pub const fn resource(&self) -> ResourceId {
        match self {
            Self::DrainResource { resource, .. } | Self::RecoverResource { resource } => *resource,
        }
    }

    fn append_signature(&self, bytes: &mut Vec<u8>) {
        match self {
            Self::DrainResource {
                resource,
                recovery_at,
            } => {
                bytes.push(0);
                bytes.extend_from_slice(&resource.0.to_le_bytes());
                match recovery_at {
                    Some(at) => {
                        bytes.push(1);
                        bytes.extend_from_slice(&at.raw().to_le_bytes());
                    }
                    None => bytes.push(0),
                }
            }
            Self::RecoverResource { resource } => {
                bytes.push(1);
                bytes.extend_from_slice(&resource.0.to_le_bytes());
            }
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
enum TopologyEpochAuthority {
    Exact { previous: u64, next: u64 },
    IncrementCurrent,
}

#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct TopologyEvent {
    epoch: TopologyEpochAuthority,
    pub changes: Vec<TopologyChange>,
}

#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct TopologyTransition {
    pub at: Tick,
    pub previous_epoch: u64,
    pub next_epoch: u64,
    pub changes: Vec<TopologyChange>,
}

impl TopologyEvent {
    pub const fn new(previous_epoch: u64, next_epoch: u64) -> Self {
        Self {
            epoch: TopologyEpochAuthority::Exact {
                previous: previous_epoch,
                next: next_epoch,
            },
            changes: Vec::new(),
        }
    }

    pub fn exact(previous_epoch: u64, next_epoch: u64, changes: Vec<TopologyChange>) -> Self {
        Self {
            epoch: TopologyEpochAuthority::Exact {
                previous: previous_epoch,
                next: next_epoch,
            },
            changes,
        }
    }

    pub fn increment_current(changes: Vec<TopologyChange>) -> Self {
        Self {
            epoch: TopologyEpochAuthority::IncrementCurrent,
            changes,
        }
    }

    pub(crate) const fn observation_epoch(&self) -> (Option<u64>, Option<u64>) {
        match self.epoch {
            TopologyEpochAuthority::Exact { previous, next } => (Some(previous), Some(next)),
            TopologyEpochAuthority::IncrementCurrent => (None, None),
        }
    }

    pub(crate) fn resolve(
        &self,
        at: Tick,
        current_epoch: u64,
    ) -> Result<TopologyTransition, EngineV2Error> {
        let (previous_epoch, next_epoch) = match self.epoch {
            TopologyEpochAuthority::Exact { previous, next } => {
                if current_epoch != previous {
                    return Err(EngineV2Error::TopologyVersion {
                        expected: previous,
                        actual: current_epoch,
                    });
                }
                let expected_next = previous
                    .checked_add(1)
                    .ok_or(EngineV2Error::IdentityOverflow("topology epoch"))?;
                if next != expected_next {
                    return Err(EngineV2Error::ModelValidation(
                        "topology transition must advance exactly one epoch".to_string(),
                    ));
                }
                (previous, next)
            }
            TopologyEpochAuthority::IncrementCurrent => (
                current_epoch,
                current_epoch
                    .checked_add(1)
                    .ok_or(EngineV2Error::IdentityOverflow("topology epoch"))?,
            ),
        };
        Ok(TopologyTransition {
            at,
            previous_epoch,
            next_epoch,
            changes: self.changes.clone(),
        })
    }

    pub(super) fn append_signature(&self, bytes: &mut Vec<u8>) {
        match self.epoch {
            TopologyEpochAuthority::Exact { previous, next } => {
                bytes.push(0);
                bytes.extend_from_slice(&previous.to_le_bytes());
                bytes.extend_from_slice(&next.to_le_bytes());
            }
            TopologyEpochAuthority::IncrementCurrent => bytes.push(1),
        }
        bytes.extend_from_slice(&(self.changes.len() as u64).to_le_bytes());
        for change in &self.changes {
            change.append_signature(bytes);
        }
    }
}
