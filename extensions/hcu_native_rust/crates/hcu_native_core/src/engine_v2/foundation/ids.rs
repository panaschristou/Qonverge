use std::sync::Arc;

use super::error::EngineV2Error;
use super::limits::{CanonicalSignatureSink, ConstructionContext};

#[cfg(test)]
use super::error::ConstructionLimitKind;
#[cfg(test)]
use super::limits::{ConstructionMetrics, MaterializationLimits};

macro_rules! define_id {
    ($name:ident, $inner:ty) => {
        #[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
        pub struct $name(pub $inner);
    };
}

define_id!(JobId, i64);
define_id!(TemplateId, u32);
define_id!(InstanceId, u64);
define_id!(ResourceId, u32);
define_id!(LaneId, u16);
define_id!(SequenceId, u64);
define_id!(AllocationId, u64);
define_id!(CursorId, u64);
define_id!(QueueId, u32);
define_id!(LockId, u32);
define_id!(TokenId, u64);
define_id!(WindowId, u64);
define_id!(CohortId, u64);
define_id!(DomainId, u64);

macro_rules! define_contiguous_id_range {
    ($name:ident, $id:ident, $tag:literal, $authority:literal, $bounds:literal) => {
        #[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
        pub struct $name {
            first: $id,
            len: u64,
        }

        impl $name {
            pub fn new(first: $id, len: u64) -> Result<Self, EngineV2Error> {
                if len == 0 {
                    return Err(EngineV2Error::ModelValidation(format!(
                        "{} must not be empty",
                        $bounds
                    )));
                }
                first
                    .0
                    .checked_add(len)
                    .ok_or(EngineV2Error::IdentityOverflow($authority))?;
                Ok(Self { first, len })
            }

            pub const fn first(self) -> $id {
                self.first
            }

            pub const fn len(self) -> u64 {
                self.len
            }

            pub const fn is_empty(self) -> bool {
                false
            }

            pub fn end_exclusive(self) -> $id {
                $id(self
                    .first
                    .0
                    .checked_add(self.len)
                    .expect("range construction validated its exclusive end"))
            }

            pub fn at(self, offset: u64) -> Result<$id, EngineV2Error> {
                if offset >= self.len {
                    return Err(EngineV2Error::ModelValidation(format!(
                        "{} offset is outside the range",
                        $bounds
                    )));
                }
                Ok($id(self
                    .first
                    .0
                    .checked_add(offset)
                    .expect("offset below a validated length cannot overflow")))
            }

            pub fn split_prefix(
                self,
                prefix_len: u64,
            ) -> Result<(Self, Option<Self>), EngineV2Error> {
                if prefix_len == 0 || prefix_len > self.len {
                    return Err(EngineV2Error::ModelValidation(format!(
                        "{} prefix length is outside the range",
                        $bounds
                    )));
                }
                let prefix = Self::new(self.first, prefix_len)?;
                let tail = if prefix_len == self.len {
                    None
                } else {
                    Some(Self::new(prefix.end_exclusive(), self.len - prefix_len)?)
                };
                Ok((prefix, tail))
            }

            pub fn canonical_bytes(self) -> Vec<u8> {
                let mut bytes = Vec::with_capacity(20);
                self.encode_signature(&mut bytes)
                    .expect("Vec-backed identity-range signatures are infallible");
                bytes
            }

            pub(crate) fn encode_signature(
                self,
                sink: &mut dyn CanonicalSignatureSink,
            ) -> Result<(), EngineV2Error> {
                sink.write_bytes($tag)?;
                sink.write_u64(self.first.0)?;
                sink.write_u64(self.len)
            }
        }
    };
}

define_contiguous_id_range!(
    InstanceRange,
    InstanceId,
    b"IRG1",
    "instance range",
    "instance identity range"
);
define_contiguous_id_range!(
    SequenceRange,
    SequenceId,
    b"SRG1",
    "sequence range",
    "sequence identity range"
);

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum ControlCoordinate {
    Sequence {
        template: TemplateId,
        index: u64,
    },
    ForkChild {
        template: TemplateId,
        index: u32,
    },
    Loop {
        template: TemplateId,
        iteration: u64,
    },
    Conditional {
        template: TemplateId,
        choice: u32,
    },
    Retry {
        template: TemplateId,
        attempt: u32,
    },
    Spawn {
        template: TemplateId,
        generation: u64,
    },
    Window {
        template: TemplateId,
        generation: u64,
    },
}

#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct ExecutionPath {
    root: TemplateId,
    coordinates: Arc<[ControlCoordinate]>,
}

impl ExecutionPath {
    pub(crate) fn new(root: TemplateId, coordinates: Vec<ControlCoordinate>) -> Self {
        Self {
            root,
            coordinates: coordinates.into(),
        }
    }

    #[cfg(test)]
    pub(crate) fn new_bounded<I>(
        root: TemplateId,
        count: usize,
        coordinates: I,
        context: &ConstructionContext<'_>,
    ) -> Result<Self, EngineV2Error>
    where
        I: IntoIterator<Item = ControlCoordinate>,
    {
        Ok(Self {
            root,
            coordinates: context.build_execution_path_slice_exact(
                count,
                coordinates,
                "execution path",
            )?,
        })
    }

    pub(crate) fn try_new_bounded<I>(
        root: TemplateId,
        count: usize,
        coordinates: I,
        context: &ConstructionContext<'_>,
    ) -> Result<Self, EngineV2Error>
    where
        I: IntoIterator<Item = Result<ControlCoordinate, EngineV2Error>>,
    {
        Ok(Self {
            root,
            coordinates: context.try_build_execution_path_slice_exact(
                count,
                coordinates,
                "execution path",
            )?,
        })
    }

    pub const fn root(&self) -> TemplateId {
        self.root
    }

    pub fn coordinates(&self) -> &[ControlCoordinate] {
        &self.coordinates
    }

    pub(crate) fn append_canonical_bytes(&self, bytes: &mut Vec<u8>) {
        self.encode_canonical_bytes(bytes)
            .expect("Vec-backed execution-path signatures are infallible");
    }

    pub(crate) fn encode_canonical_bytes(
        &self,
        sink: &mut dyn CanonicalSignatureSink,
    ) -> Result<(), EngineV2Error> {
        sink.write_u32(self.root.0)?;
        sink.write_len(self.coordinates.len(), "execution path coordinate count")?;
        for coordinate in self.coordinates.iter() {
            coordinate.encode_canonical_bytes(sink)?;
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct DecisionIdentity {
    pub job: JobId,
    pub site: TemplateId,
    pub path: ExecutionPath,
}

impl DecisionIdentity {
    pub fn canonical_bytes(&self) -> Vec<u8> {
        let mut bytes = b"DID1".to_vec();
        bytes.extend_from_slice(&self.job.0.to_le_bytes());
        bytes.extend_from_slice(&self.site.0.to_le_bytes());
        self.path.append_canonical_bytes(&mut bytes);
        bytes
    }
}

impl ControlCoordinate {
    fn encode_canonical_bytes(
        self,
        sink: &mut dyn CanonicalSignatureSink,
    ) -> Result<(), EngineV2Error> {
        match self {
            Self::Sequence { template, index } => {
                sink.write_u8(0)?;
                sink.write_u32(template.0)?;
                sink.write_u64(index)?;
            }
            Self::ForkChild { template, index } => {
                sink.write_u8(1)?;
                sink.write_u32(template.0)?;
                sink.write_u32(index)?;
            }
            Self::Loop {
                template,
                iteration,
            } => {
                sink.write_u8(2)?;
                sink.write_u32(template.0)?;
                sink.write_u64(iteration)?;
            }
            Self::Conditional { template, choice } => {
                sink.write_u8(3)?;
                sink.write_u32(template.0)?;
                sink.write_u32(choice)?;
            }
            Self::Retry { template, attempt } => {
                sink.write_u8(4)?;
                sink.write_u32(template.0)?;
                sink.write_u32(attempt)?;
            }
            Self::Spawn {
                template,
                generation,
            } => {
                sink.write_u8(5)?;
                sink.write_u32(template.0)?;
                sink.write_u64(generation)?;
            }
            Self::Window {
                template,
                generation,
            } => {
                sink.write_u8(6)?;
                sink.write_u32(template.0)?;
                sink.write_u64(generation)?;
            }
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct SpawnCoordinate {
    pub spawn: TemplateId,
    pub generation: u64,
}

#[derive(Clone, Debug, Default, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct ExecutionScope {
    coordinates: Arc<[SpawnCoordinate]>,
}

impl ExecutionScope {
    pub fn root() -> Self {
        Self {
            coordinates: Arc::from([]),
        }
    }

    pub(crate) fn new_bounded<I>(
        count: usize,
        coordinates: I,
        context: &ConstructionContext<'_>,
    ) -> Result<Self, EngineV2Error>
    where
        I: IntoIterator<Item = SpawnCoordinate>,
    {
        Ok(Self {
            coordinates: context.build_execution_path_slice_exact(
                count,
                coordinates,
                "execution scope",
            )?,
        })
    }

    pub fn child(&self, spawn: TemplateId, generation: u64) -> Self {
        let mut coordinates = self.coordinates.to_vec();
        coordinates.push(SpawnCoordinate { spawn, generation });
        Self {
            coordinates: coordinates.into(),
        }
    }

    pub fn coordinates(&self) -> &[SpawnCoordinate] {
        &self.coordinates
    }

    #[cfg(test)]
    pub(in crate::engine_v2) fn retained_storage_references_for_test(&self) -> usize {
        Arc::strong_count(&self.coordinates)
    }

    pub(crate) fn is_ancestor_of(&self, descendant: &Self) -> bool {
        descendant.coordinates.starts_with(&self.coordinates)
    }

    pub(crate) fn append_signature(&self, bytes: &mut Vec<u8>) {
        self.encode_signature(bytes)
            .expect("Vec-backed execution-scope signatures are infallible");
    }

    pub(crate) fn encode_signature(
        &self,
        sink: &mut dyn CanonicalSignatureSink,
    ) -> Result<(), EngineV2Error> {
        sink.write_len(self.coordinates.len(), "execution scope coordinate count")?;
        for coordinate in self.coordinates.iter() {
            sink.write_u32(coordinate.spawn.0)?;
            sink.write_u64(coordinate.generation)?;
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct LogicalOpId {
    pub job: JobId,
    pub template: TemplateId,
    pub scope: ExecutionScope,
    pub iteration: u64,
    pub branch: u32,
    pub attempt: u32,
    pub instance: u64,
}

impl LogicalOpId {
    pub fn new(
        job: JobId,
        template: TemplateId,
        iteration: u64,
        branch: u32,
        attempt: u32,
        instance: u64,
    ) -> Self {
        Self {
            job,
            template,
            scope: ExecutionScope::root(),
            iteration,
            branch,
            attempt,
            instance,
        }
    }

    pub fn with_scope(mut self, scope: ExecutionScope) -> Self {
        self.scope = scope;
        self
    }
}

#[cfg(test)]
#[path = "../tests/foundation/ids.rs"]
mod tests;
