use crate::engine_v2::foundation::limits::CanonicalSignatureSink;
use crate::engine_v2::foundation::{EngineV2Error, InstanceId, JobId, TemplateId};

use super::StructuralFamilyDescriptor;

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub(crate) struct StructuralFamilyKey {
    job: JobId,
    root: TemplateId,
    domain_start: u64,
    first_instance: InstanceId,
}

impl StructuralFamilyKey {
    pub(crate) fn from_descriptor(descriptor: &StructuralFamilyDescriptor) -> Self {
        Self {
            job: descriptor.authority().job(),
            root: descriptor.authority().root(),
            domain_start: descriptor.domain().start(),
            first_instance: descriptor.instances().first(),
        }
    }

    pub(crate) fn append_signature(&self, bytes: &mut Vec<u8>) {
        bytes.extend_from_slice(&self.job.0.to_le_bytes());
        bytes.extend_from_slice(&self.root.0.to_le_bytes());
        bytes.extend_from_slice(&self.domain_start.to_le_bytes());
        bytes.extend_from_slice(&self.first_instance.0.to_le_bytes());
    }

    pub(crate) fn encode_signature(
        self,
        sink: &mut dyn CanonicalSignatureSink,
    ) -> Result<(), EngineV2Error> {
        sink.write_i64(self.job.0)?;
        sink.write_u32(self.root.0)?;
        sink.write_u64(self.domain_start)?;
        sink.write_u64(self.first_instance.0)
    }

    pub(crate) const fn domain_start(&self) -> u64 {
        self.domain_start
    }

    #[cfg(test)]
    pub(crate) const fn new_for_test(
        job: JobId,
        root: TemplateId,
        domain_start: u64,
        first_instance: InstanceId,
    ) -> Self {
        Self {
            job,
            root,
            domain_start,
            first_instance,
        }
    }
}
