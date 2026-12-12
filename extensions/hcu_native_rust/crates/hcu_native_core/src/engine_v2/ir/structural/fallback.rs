use crate::engine_v2::foundation::limits::CanonicalSignatureSink;
use crate::engine_v2::foundation::EngineV2Error;

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum StructuralFallbackReason {
    NestedCursorRoot,
    PartiallyMaterializedSpawn,
    HeterogeneousChild,
    DynamicOwnership,
    BindingHints,
    UnsupportedControlFrame,
}

impl StructuralFallbackReason {
    pub(crate) fn append_signature(self, bytes: &mut Vec<u8>) {
        self.encode_signature(bytes)
            .expect("Vec-backed fallback signatures are infallible");
    }

    pub(crate) fn encode_signature(
        self,
        sink: &mut dyn CanonicalSignatureSink,
    ) -> Result<(), EngineV2Error> {
        sink.write_u8(match self {
            Self::NestedCursorRoot => 0,
            Self::PartiallyMaterializedSpawn => 1,
            Self::HeterogeneousChild => 2,
            Self::DynamicOwnership => 3,
            Self::BindingHints => 4,
            Self::UnsupportedControlFrame => 5,
        })
    }
}
