//! Raw and materialized native job schemas.

mod native;
mod quality;
mod raw;
mod stage;

pub use native::NativeJobSpec;
pub use quality::{
    NativeQualityLoadSheddingContract, NativeQualityLoadSheddingDerivedFacts,
    NativeQualityLoadSheddingRawFacts,
};
pub use raw::{RawDqcPubSpec, RawJobSpec};
pub use stage::NativeStageTask;

#[cfg(test)]
pub(in crate::api) use quality::ceil_quality;
