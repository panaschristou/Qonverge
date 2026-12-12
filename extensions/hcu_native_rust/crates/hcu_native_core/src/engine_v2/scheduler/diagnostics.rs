use std::collections::BTreeMap;

use crate::engine_v2::foundation::EngineV2Error;
use crate::engine_v2::scheduler::BoundaryReason;

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct Diagnostics {
    pub explicit_kernel_steps: u64,
    pub boundary_reasons: BTreeMap<BoundaryReason, u64>,
    pub invariant_failures: u64,
    pub max_resident_scheduler_objects: u64,
}

impl Diagnostics {
    pub fn record_boundary(&mut self, boundary: BoundaryReason) -> Result<(), EngineV2Error> {
        let count = self.boundary_reasons.entry(boundary).or_default();
        *count = count
            .checked_add(1)
            .ok_or(EngineV2Error::IdentityOverflow("diagnostics boundary"))?;
        Ok(())
    }

    pub(crate) fn append_signature(&self, bytes: &mut Vec<u8>) {
        bytes.extend_from_slice(b"DIA1");
        bytes.push(1);
        bytes.extend_from_slice(&self.explicit_kernel_steps.to_le_bytes());
        bytes.push(3);
        bytes.extend_from_slice(&self.invariant_failures.to_le_bytes());
        bytes.push(4);
        bytes.extend_from_slice(&self.max_resident_scheduler_objects.to_le_bytes());
        bytes.push(5);
        bytes.extend_from_slice(&(self.boundary_reasons.len() as u64).to_le_bytes());
        for (reason, count) in &self.boundary_reasons {
            reason.append_signature(bytes);
            bytes.extend_from_slice(&count.to_le_bytes());
        }
    }
}

#[cfg(test)]
#[path = "../tests/runtime/diagnostics.rs"]
mod tests;
